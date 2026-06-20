package metrics_test

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"gateway/internal/metrics"
)

func newIsolatedMetrics(t *testing.T) *metrics.Metrics {
	t.Helper()
	return metrics.New(prometheus.NewRegistry())
}

func TestNew_AllFieldsNonNil(t *testing.T) {
	m := newIsolatedMetrics(t)
	if m.RequestsTotal == nil {
		t.Error("RequestsTotal is nil")
	}
	if m.RequestDuration == nil {
		t.Error("RequestDuration is nil")
	}
	if m.RequestsInFlight == nil {
		t.Error("RequestsInFlight is nil")
	}
	if m.UpstreamHealth == nil {
		t.Error("UpstreamHealth is nil")
	}
	if m.CBState == nil {
		t.Error("CBState is nil")
	}
	if m.RateLimitRejected == nil {
		t.Error("RateLimitRejected is nil")
	}
	if m.AuthFailures == nil {
		t.Error("AuthFailures is nil")
	}
	if m.CacheHits == nil {
		t.Error("CacheHits is nil")
	}
	if m.CacheMisses == nil {
		t.Error("CacheMisses is nil")
	}
	if m.AITokens == nil {
		t.Error("AITokens is nil")
	}
	if m.KafkaPublishErrors == nil {
		t.Error("KafkaPublishErrors is nil")
	}
}

func TestNew_IsolatedRegistriesDoNotConflict(t *testing.T) {
	// Two isolated registries must not panic on registration.
	_ = metrics.New(prometheus.NewRegistry())
	_ = metrics.New(prometheus.NewRegistry())
}

func TestRequestsTotal_Increment(t *testing.T) {
	m := newIsolatedMetrics(t)
	m.RequestsTotal.WithLabelValues("GET", "/api", "http://up:8080", "200", "t1").Inc()
	m.RequestsTotal.WithLabelValues("GET", "/api", "http://up:8080", "200", "t1").Inc()
	m.RequestsTotal.WithLabelValues("POST", "/api", "http://up:8080", "201", "t1").Inc()

	got := testutil.ToFloat64(m.RequestsTotal.WithLabelValues("GET", "/api", "http://up:8080", "200", "t1"))
	if got != 2 {
		t.Errorf("requests_total[GET/200] = %v; want 2", got)
	}
	got = testutil.ToFloat64(m.RequestsTotal.WithLabelValues("POST", "/api", "http://up:8080", "201", "t1"))
	if got != 1 {
		t.Errorf("requests_total[POST/201] = %v; want 1", got)
	}
}

func TestRateLimitRejected_Increment(t *testing.T) {
	m := newIsolatedMetrics(t)
	m.RateLimitRejected.WithLabelValues("tenant-1", "route-abc").Inc()
	m.RateLimitRejected.WithLabelValues("tenant-1", "route-abc").Inc()

	if got := testutil.ToFloat64(m.RateLimitRejected.WithLabelValues("tenant-1", "route-abc")); got != 2 {
		t.Errorf("ratelimit_rejected_total = %v; want 2", got)
	}
}

func TestAuthFailures_MultipleReasons(t *testing.T) {
	m := newIsolatedMetrics(t)
	m.AuthFailures.WithLabelValues("expired", "POST").Inc()
	m.AuthFailures.WithLabelValues("expired", "POST").Inc()
	m.AuthFailures.WithLabelValues("missing", "GET").Inc()
	m.AuthFailures.WithLabelValues("revoked", "DELETE").Inc()

	for _, tc := range []struct {
		reason, method string
		want           float64
	}{
		{"expired", "POST", 2},
		{"missing", "GET", 1},
		{"revoked", "DELETE", 1},
	} {
		got := testutil.ToFloat64(m.AuthFailures.WithLabelValues(tc.reason, tc.method))
		if got != tc.want {
			t.Errorf("auth_failures[%s/%s] = %v; want %v", tc.reason, tc.method, got, tc.want)
		}
	}
}

func TestUpstreamHealth_Gauge(t *testing.T) {
	m := newIsolatedMetrics(t)
	m.UpstreamHealth.WithLabelValues("up-1").Set(1)
	if got := testutil.ToFloat64(m.UpstreamHealth.WithLabelValues("up-1")); got != 1 {
		t.Errorf("upstream_health = %v; want 1", got)
	}
	m.UpstreamHealth.WithLabelValues("up-1").Set(0)
	if got := testutil.ToFloat64(m.UpstreamHealth.WithLabelValues("up-1")); got != 0 {
		t.Errorf("upstream_health = %v; want 0 after set", got)
	}
}

func TestCBState_NumericValues(t *testing.T) {
	m := newIsolatedMetrics(t)
	for _, tc := range []struct {
		state float64
		label string
	}{
		{0, "closed"},
		{1, "open"},
		{2, "half_open"},
	} {
		m.CBState.WithLabelValues("up-x").Set(tc.state)
		if got := testutil.ToFloat64(m.CBState.WithLabelValues("up-x")); got != tc.state {
			t.Errorf("cb_state[%s] = %v; want %v", tc.label, got, tc.state)
		}
	}
}

func TestRequestsInFlight_IncDec(t *testing.T) {
	m := newIsolatedMetrics(t)
	m.RequestsInFlight.WithLabelValues("http://up:8080").Inc()
	m.RequestsInFlight.WithLabelValues("http://up:8080").Inc()
	m.RequestsInFlight.WithLabelValues("http://up:8080").Dec()

	if got := testutil.ToFloat64(m.RequestsInFlight.WithLabelValues("http://up:8080")); got != 1 {
		t.Errorf("requests_in_flight = %v; want 1", got)
	}
}

func TestCacheHits_CacheMisses(t *testing.T) {
	m := newIsolatedMetrics(t)
	m.CacheHits.WithLabelValues("redis", "jwt").Inc()
	m.CacheHits.WithLabelValues("redis", "jwt").Inc()
	m.CacheMisses.WithLabelValues("redis", "route").Inc()

	if got := testutil.ToFloat64(m.CacheHits.WithLabelValues("redis", "jwt")); got != 2 {
		t.Errorf("cache_hits[jwt] = %v; want 2", got)
	}
	if got := testutil.ToFloat64(m.CacheMisses.WithLabelValues("redis", "route")); got != 1 {
		t.Errorf("cache_misses[route] = %v; want 1", got)
	}
}

func TestAITokens_Increment(t *testing.T) {
	m := newIsolatedMetrics(t)
	m.AITokens.WithLabelValues("gpt-4", "t1", "input").Add(320)
	m.AITokens.WithLabelValues("gpt-4", "t1", "output").Add(180)

	if got := testutil.ToFloat64(m.AITokens.WithLabelValues("gpt-4", "t1", "input")); got != 320 {
		t.Errorf("ai_tokens[input] = %v; want 320", got)
	}
	if got := testutil.ToFloat64(m.AITokens.WithLabelValues("gpt-4", "t1", "output")); got != 180 {
		t.Errorf("ai_tokens[output] = %v; want 180", got)
	}
}

func TestKafkaPublishErrors_Increment(t *testing.T) {
	m := newIsolatedMetrics(t)
	m.KafkaPublishErrors.WithLabelValues("gateway.access").Inc()

	if got := testutil.ToFloat64(m.KafkaPublishErrors.WithLabelValues("gateway.access")); got != 1 {
		t.Errorf("kafka_publish_errors = %v; want 1", got)
	}
}
