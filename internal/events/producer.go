package events

import (
	"context"
	"encoding/json"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"gateway/internal/metrics"
)

const (
	channelCap   = 10_000
	numWorkers   = 8
	batchMaxSize = 500
	batchTimeout = 50 * time.Millisecond
)

type topicWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

type outMsg struct {
	topic string
	value []byte
}

// Producer batches events onto an internal channel and publishes to Kafka
// asynchronously via a pool of 8 worker goroutines.
// A nil *Producer is safe — Publish is a no-op.
type Producer struct {
	ch      chan outMsg
	writers map[string]topicWriter
	m       *metrics.Metrics
	log     *zap.Logger
	wg      sync.WaitGroup
	once    sync.Once
	closed  uint32 // atomic flag set in Close
}

// New returns a Producer connected to brokers.
// Returns nil (no-op) when brokers is empty.
func New(brokers []string, m *metrics.Metrics, log *zap.Logger) *Producer {
	if len(brokers) == 0 {
		return nil
	}
	all := []string{TopicAccess, TopicAuth, TopicErrors, TopicAIUsage, TopicAdmin}
	writers := make(map[string]topicWriter, len(all))
	for _, t := range all {
		writers[t] = &kafka.Writer{
			Addr:     kafka.TCP(brokers...),
			Topic:    t,
			Balancer: &kafka.LeastBytes{},
		}
	}
	go ensureTopics(context.Background(), brokers, log)
	return newWithWriters(writers, m, log)
}

func newWithWriters(writers map[string]topicWriter, m *metrics.Metrics, log *zap.Logger) *Producer {
	p := &Producer{
		ch:      make(chan outMsg, channelCap),
		writers: writers,
		m:       m,
		log:     log,
	}
	for i := 0; i < numWorkers; i++ {
		p.wg.Add(1)
		go p.worker()
	}
	return p
}

func (p *Producer) Publish(topic string, event any) {
	if p == nil || atomic.LoadUint32(&p.closed) == 1 {
		return
	}
	b, err := json.Marshal(event)
	if err != nil {
		p.log.Error("kafka: marshal error", zap.String("topic", topic), zap.Error(err))
		return
	}
	select {
	case p.ch <- outMsg{topic: topic, value: b}:
	default:
		if p.m != nil {
			p.m.KafkaPublishErrors.WithLabelValues(topic).Inc()
		}
		p.log.Warn("kafka: channel full, event dropped", zap.String("topic", topic))
	}
}

func (p *Producer) Close(ctx context.Context) {
	if p == nil {
		return
	}
	p.once.Do(func() {
		atomic.StoreUint32(&p.closed, 1)
		close(p.ch)
	})

	done := make(chan struct{})
	go func() { p.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		p.log.Warn("kafka producer: shutdown timed out; some events may be lost")
	}
	for _, w := range p.writers {
		_ = w.Close()
	}
}

func (p *Producer) worker() {
	defer p.wg.Done()
	// Recovery runs first (LIFO), increments wg and restarts the goroutine,
	// then Done() runs and decrements wg — net count stays the same.
	defer func() {
		if r := recover(); r != nil {
			p.log.Error("kafka worker panic recovered", zap.Any("panic", r))
			if atomic.LoadUint32(&p.closed) == 0 {
				p.wg.Add(1)
				go p.worker()
			}
		}
	}()

	batch := make([]outMsg, 0, batchMaxSize)
	timer := time.NewTimer(batchTimeout)
	defer timer.Stop()

	flush := func() {
		if len(batch) == 0 {
			return
		}
		byTopic := make(map[string][]kafka.Message, 4)
		for _, msg := range batch {
			byTopic[msg.topic] = append(byTopic[msg.topic], kafka.Message{Value: msg.value})
		}
		batch = batch[:0]

		for topic, msgs := range byTopic {
			w, ok := p.writers[topic]
			if !ok {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := w.WriteMessages(ctx, msgs...); err != nil {
				p.log.Error("kafka: write error",
					zap.String("topic", topic),
					zap.Int("count", len(msgs)),
					zap.Error(err),
				)
				if p.m != nil {
					p.m.KafkaPublishErrors.WithLabelValues(topic).Add(float64(len(msgs)))
				}
			}
			cancel()
		}
	}

	for {
		select {
		case msg, ok := <-p.ch:
			if !ok {
				flush()
				return
			}
			batch = append(batch, msg)
			if len(batch) >= batchMaxSize {
				flush()
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(batchTimeout)
			}
		case <-timer.C:
			flush()
			timer.Reset(batchTimeout)
		}
	}
}

func ensureTopics(ctx context.Context, brokers []string, log *zap.Logger) {
	conn, err := kafka.DialContext(ctx, "tcp", brokers[0])
	if err != nil {
		log.Debug("kafka: topic auto-create skipped (dial)", zap.Error(err))
		return
	}
	defer conn.Close()

	ctrl, err := conn.Controller()
	if err != nil {
		log.Debug("kafka: topic auto-create skipped (controller)", zap.Error(err))
		return
	}
	ctrlConn, err := kafka.DialContext(ctx, "tcp", net.JoinHostPort(ctrl.Host, strconv.Itoa(ctrl.Port)))
	if err != nil {
		log.Debug("kafka: topic auto-create skipped (ctrl conn)", zap.Error(err))
		return
	}
	defer ctrlConn.Close()

	_ = ctrlConn.CreateTopics(
		kafka.TopicConfig{Topic: TopicAccess, NumPartitions: 24, ReplicationFactor: 1},
		kafka.TopicConfig{Topic: TopicAuth, NumPartitions: 12, ReplicationFactor: 1},
		kafka.TopicConfig{Topic: TopicErrors, NumPartitions: 12, ReplicationFactor: 1},
		kafka.TopicConfig{Topic: TopicAIUsage, NumPartitions: 12, ReplicationFactor: 1},
		kafka.TopicConfig{Topic: TopicAdmin, NumPartitions: 6, ReplicationFactor: 1},
	)
	log.Info("kafka: topics ensured",
		zap.Strings("topics", []string{TopicAccess, TopicAuth, TopicErrors, TopicAIUsage, TopicAdmin}),
	)
}
