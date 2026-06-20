package events

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"gateway/internal/metrics"
)

// ── mock writer ───────────────────────────────────────────────────────────────

type mockWriter struct {
	mu   sync.Mutex
	msgs []kafka.Message
	err  error
}

func (m *mockWriter) WriteMessages(_ context.Context, msgs ...kafka.Message) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return m.err
	}
	m.msgs = append(m.msgs, msgs...)
	return nil
}

func (m *mockWriter) Close() error { return nil }

func (m *mockWriter) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.msgs)
}

// ── helpers ───────────────────────────────────────────────────────────────────

func newTestProducer(t *testing.T) (*Producer, map[string]*mockWriter) {
	t.Helper()
	all := []string{TopicAccess, TopicAuth, TopicErrors, TopicAIUsage, TopicAdmin}
	mocks := make(map[string]*mockWriter, len(all))
	writers := make(map[string]topicWriter, len(all))
	for _, topic := range all {
		mw := &mockWriter{}
		mocks[topic] = mw
		writers[topic] = mw
	}
	m := metrics.New(prometheus.NewRegistry())
	p := newWithWriters(writers, m, zap.NewNop())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		p.Close(ctx)
	})
	return p, mocks
}

func kafkaPublishErrors(reg *prometheus.Registry) float64 {
	mfs, _ := reg.Gather()
	for _, mf := range mfs {
		if mf.GetName() == "gateway_kafka_publish_errors_total" {
			var total float64
			for _, m := range mf.GetMetric() {
				total += m.GetCounter().GetValue()
			}
			return total
		}
	}
	return 0
}

// ── tests ─────────────────────────────────────────────────────────────────────

func TestPublish_NilProducer(t *testing.T) {
	var p *Producer
	p.Publish(TopicAccess, AccessEvent{Method: "GET"}) // must not panic
}

func TestPublish_SendsToWriter(t *testing.T) {
	p, mocks := newTestProducer(t)
	p.Publish(TopicAccess, AccessEvent{Method: "GET", Path: "/test", StatusCode: 200})
	time.Sleep(200 * time.Millisecond)
	if got := mocks[TopicAccess].count(); got != 1 {
		t.Errorf("TopicAccess: want 1 message got %d", got)
	}
}

func TestPublish_RoutesToCorrectTopic(t *testing.T) {
	p, mocks := newTestProducer(t)
	p.Publish(TopicAuth, AuthEvent{Reason: "expired"})
	p.Publish(TopicErrors, ErrorEvent{StatusCode: 503})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	p.Close(ctx)

	if got := mocks[TopicAuth].count(); got != 1 {
		t.Errorf("TopicAuth: want 1 got %d", got)
	}
	if got := mocks[TopicErrors].count(); got != 1 {
		t.Errorf("TopicErrors: want 1 got %d", got)
	}
	if got := mocks[TopicAccess].count(); got != 0 {
		t.Errorf("TopicAccess: want 0 got %d (incorrect routing)", got)
	}
}

func TestPublish_MultipleEvents_AllDelivered(t *testing.T) {
	p, mocks := newTestProducer(t)

	const n = 300
	for i := 0; i < n; i++ {
		p.Publish(TopicAccess, AccessEvent{StatusCode: 200})
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	p.Close(ctx)

	if got := mocks[TopicAccess].count(); got != n {
		t.Errorf("after Close: want %d events delivered, got %d", n, got)
	}
}

func TestClose_DrainsBeforeShutdown(t *testing.T) {
	p, mocks := newTestProducer(t)

	const n = 50
	for i := 0; i < n; i++ {
		p.Publish(TopicAdmin, AdminEvent{Action: "test"})
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	p.Close(ctx)

	if got := mocks[TopicAdmin].count(); got != n {
		t.Errorf("Close did not drain: want %d flushed, got %d", n, got)
	}
}

func TestWriteError_IncrementsMetric(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)

	errWriter := &mockWriter{err: errors.New("kafka unavailable")}
	writers := map[string]topicWriter{TopicAccess: errWriter}
	p := newWithWriters(writers, m, zap.NewNop())

	p.Publish(TopicAccess, AccessEvent{StatusCode: 200})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	p.Close(ctx)

	if got := kafkaPublishErrors(reg); got == 0 {
		t.Error("expected gateway_kafka_publish_errors_total > 0 after write error")
	}
}

func TestPublish_AfterClose_IsNoop(t *testing.T) {
	p, mocks := newTestProducer(t)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	p.Close(ctx) // close first

	p.Publish(TopicAccess, AccessEvent{Method: "GET"}) // must not panic or block

	time.Sleep(100 * time.Millisecond)
	if got := mocks[TopicAccess].count(); got != 0 {
		t.Errorf("publish after close: want 0 messages got %d", got)
	}
}

func TestNew_NilBrokers_ReturnsNil(t *testing.T) {
	p := New(nil, nil, zap.NewNop())
	if p != nil {
		t.Error("New(nil brokers) should return nil")
	}
	// Calling Publish on nil must not panic
	p.Publish(TopicAccess, AccessEvent{})
}
