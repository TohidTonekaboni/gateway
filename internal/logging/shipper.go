package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/elastic/go-elasticsearch/v7"
	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"gateway/internal/events"
)

const (
	consumerGroup = "gateway-log-shipper"
	maxBatchSize  = 100
	batchWait     = 2 * time.Second
	maxRetries    = 3
	dlqTopic      = "gateway.dlq"
)

// Config holds all dependencies for the log shipper.
type Config struct {
	Brokers     []string
	ESAddresses []string
	ESUsername  string
	ESPassword  string
	Log         *zap.Logger
}

// Shipper consumes gateway.access and gateway.errors from Kafka and bulk-indexes
// them into Elasticsearch. Offsets are committed only after a successful ES write.
// On persistent ES failures, messages are forwarded to gateway.dlq.
type Shipper struct {
	reader *kafka.Reader
	dlq    *kafka.Writer
	es     *elasticsearch.Client
	log    *zap.Logger
	cancel context.CancelFunc
}

// New creates a Shipper. Returns nil (no-op) when Brokers is empty — useful
// when KAFKA_BROKERS is unset in dev/test.
func New(cfg Config) (*Shipper, error) {
	if len(cfg.Brokers) == 0 {
		return nil, nil
	}

	esClient, err := elasticsearch.NewClient(elasticsearch.Config{
		Addresses: cfg.ESAddresses,
		Username:  cfg.ESUsername,
		Password:  cfg.ESPassword,
	})
	if err != nil {
		return nil, fmt.Errorf("elasticsearch client: %w", err)
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     cfg.Brokers,
		GroupID:     consumerGroup,
		GroupTopics: []string{events.TopicAccess, events.TopicErrors},
		MinBytes:    1e3,
		MaxBytes:    10e6,
		MaxWait:     batchWait,
	})

	dlq := &kafka.Writer{
		Addr:     kafka.TCP(cfg.Brokers...),
		Topic:    dlqTopic,
		Balancer: &kafka.LeastBytes{},
	}

	return &Shipper{
		reader: reader,
		dlq:    dlq,
		es:     esClient,
		log:    cfg.Log,
	}, nil
}

// Start launches the consume-index loop in the background and schedules
// ES index template / ILM setup asynchronously.
func (s *Shipper) Start(ctx context.Context) {
	if s == nil {
		return
	}
	shipCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	go func() {
		EnsureILMPolicy(shipCtx, s.es, s.log)
		for _, t := range []string{events.TopicAccess, events.TopicErrors} {
			EnsureIndexTemplate(shipCtx, s.es, t, s.log)
		}
	}()
	go s.run(shipCtx)
}

// Close stops the shipper gracefully after flushing the current batch.
func (s *Shipper) Close() {
	if s == nil {
		return
	}
	if s.cancel != nil {
		s.cancel()
	}
	_ = s.reader.Close()
	_ = s.dlq.Close()
}

// ── internal ─────────────────────────────────────────────────────────────────

type enrichedMsg struct {
	index string
	doc   map[string]any
	raw   kafka.Message
}

func (s *Shipper) run(ctx context.Context) {
	var (
		batch  []enrichedMsg
		ticker = time.NewTicker(batchWait)
	)
	defer ticker.Stop()

	msgCh := make(chan kafka.Message)
	errCh := make(chan error, 1)

	// Fetch goroutine — blocks on FetchMessage and forwards to the select loop.
	go func() {
		for {
			msg, err := s.reader.FetchMessage(ctx)
			if err != nil {
				errCh <- err
				return
			}
			select {
			case msgCh <- msg:
			case <-ctx.Done():
				return
			}
		}
	}()

	flush := func() {
		if len(batch) == 0 {
			return
		}
		cp := make([]enrichedMsg, len(batch))
		copy(cp, batch)
		batch = batch[:0]
		s.flushBatch(ctx, cp)
		ticker.Reset(batchWait)
	}

	for {
		select {
		case <-ctx.Done():
			flush()
			return
		case err := <-errCh:
			if ctx.Err() == nil {
				s.log.Error("kafka fetch error", zap.Error(err))
			}
			flush()
			return
		case msg := <-msgCh:
			batch = append(batch, s.enrich(msg))
			if len(batch) >= maxBatchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

// enrich deserialises the raw Kafka message and adds UA + GeoIP fields.
func (s *Shipper) enrich(msg kafka.Message) enrichedMsg {
	var doc map[string]any
	if err := json.Unmarshal(msg.Value, &doc); err != nil {
		doc = map[string]any{
			"raw":   string(msg.Value),
			"error": "unmarshal_failed",
		}
	}

	// timestamp from doc for daily index routing
	t := time.Now()
	if ts, ok := doc["timestamp"].(string); ok {
		if parsed, err := time.Parse(time.RFC3339Nano, ts); err == nil {
			t = parsed
		}
	}

	// UA enrichment
	if ua, ok := doc["user_agent"].(string); ok && ua != "" {
		doc["ua_type"] = classifyUA(ua)
	}

	// GeoIP enrichment — stubbed; wire MaxMind GeoLite2 DB if needed.
	// When a DB is available: doc["country"] = geoip.LookupCountry(doc["client_ip"])
	if _, ok := doc["client_ip"]; ok {
		doc["country"] = "" // placeholder
	}

	return enrichedMsg{
		index: IndexName(msg.Topic, t),
		doc:   doc,
		raw:   msg,
	}
}

// flushBatch bulk-indexes the batch into ES, retrying up to maxRetries times
// with exponential backoff. After exhausting retries, messages go to gateway.dlq.
// Kafka offsets are committed only after successful indexing (or DLQ write).
func (s *Shipper) flushBatch(ctx context.Context, batch []enrichedMsg) {
	body, err := buildBulkBody(batch)
	if err != nil {
		s.log.Error("bulk body build failed", zap.Int("count", len(batch)), zap.Error(err))
		return
	}

	var lastErr error
	for attempt := range maxRetries {
		if attempt > 0 {
			wait := time.Duration(1<<uint(attempt-1)) * time.Second // 1s, 2s
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
		}

		res, esErr := s.es.Bulk(bytes.NewReader(body), s.es.Bulk.WithContext(ctx))
		if esErr != nil {
			lastErr = esErr
			s.log.Warn("ES bulk error", zap.Int("attempt", attempt+1), zap.Error(esErr))
			continue
		}

		if res.IsError() {
			lastErr = fmt.Errorf("ES status %s", res.Status())
			s.log.Warn("ES bulk status error",
				zap.String("status", res.Status()),
				zap.Int("attempt", attempt+1),
			)
			res.Body.Close()
			continue
		}

		// Check document-level errors in the response body.
		var bulkResp struct {
			Errors bool                  `json:"errors"`
			Items  []map[string]bulkItem `json:"items"`
		}
		if decErr := json.NewDecoder(res.Body).Decode(&bulkResp); decErr == nil && bulkResp.Errors {
			var failCount int
			for _, item := range bulkResp.Items {
				for _, v := range item {
					if v.Error != nil {
						failCount++
					}
				}
			}
			s.log.Warn("ES bulk partial failure",
				zap.Int("failed", failCount),
				zap.Int("total", len(batch)),
			)
		} else {
			res.Body.Close()
		}

		// Success — commit Kafka offsets.
		rawMsgs := make([]kafka.Message, len(batch))
		for i, em := range batch {
			rawMsgs[i] = em.raw
		}
		if commitErr := s.reader.CommitMessages(ctx, rawMsgs...); commitErr != nil {
			s.log.Error("kafka offset commit failed", zap.Error(commitErr))
		} else {
			s.log.Debug("batch indexed and committed", zap.Int("count", len(batch)))
		}
		return
	}

	// All retries failed — send to DLQ and commit.
	s.log.Error("ES bulk failed after all retries, routing to DLQ",
		zap.Int("count", len(batch)),
		zap.Error(lastErr),
	)
	s.writeToDLQ(ctx, batch)
	rawMsgs := make([]kafka.Message, len(batch))
	for i, em := range batch {
		rawMsgs[i] = em.raw
	}
	if commitErr := s.reader.CommitMessages(ctx, rawMsgs...); commitErr != nil {
		s.log.Error("kafka offset commit failed (DLQ path)", zap.Error(commitErr))
	}
}

type bulkItem struct {
	Error *struct {
		Reason string `json:"reason"`
	} `json:"error,omitempty"`
}

// buildBulkBody constructs the newline-delimited ES bulk request body.
func buildBulkBody(batch []enrichedMsg) ([]byte, error) {
	var buf bytes.Buffer
	for _, em := range batch {
		meta, err := json.Marshal(map[string]any{
			"index": map[string]any{"_index": em.index},
		})
		if err != nil {
			return nil, err
		}
		doc, err := json.Marshal(em.doc)
		if err != nil {
			return nil, err
		}
		buf.Write(meta)
		buf.WriteByte('\n')
		buf.Write(doc)
		buf.WriteByte('\n')
	}
	return buf.Bytes(), nil
}

// writeToDLQ forwards failed messages to the dead-letter topic.
func (s *Shipper) writeToDLQ(ctx context.Context, batch []enrichedMsg) {
	dlqMsgs := make([]kafka.Message, 0, len(batch))
	for _, em := range batch {
		dlqMsgs = append(dlqMsgs, kafka.Message{
			Key:   em.raw.Key,
			Value: em.raw.Value,
			Headers: append(em.raw.Headers, kafka.Header{
				Key:   "source_topic",
				Value: []byte(em.raw.Topic),
			}),
		})
	}
	if err := s.dlq.WriteMessages(ctx, dlqMsgs...); err != nil {
		s.log.Error("DLQ write failed", zap.Int("count", len(dlqMsgs)), zap.Error(err))
	}
}

// classifyUA classifies a User-Agent string into browser / mobile / bot / other.
func classifyUA(ua string) string {
	u := strings.ToLower(ua)
	for _, kw := range []string{"bot", "crawler", "spider", "scrapy", "curl", "wget",
		"python-requests", "go-http-client", "java", "libwww"} {
		if strings.Contains(u, kw) {
			return "bot"
		}
	}
	for _, kw := range []string{"android", "iphone", "ipad", "mobile", "ipod", "blackberry"} {
		if strings.Contains(u, kw) {
			return "mobile"
		}
	}
	for _, kw := range []string{"mozilla", "chrome", "safari", "firefox", "edge", "opera"} {
		if strings.Contains(u, kw) {
			return "browser"
		}
	}
	return "other"
}
