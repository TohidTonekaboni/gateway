package metrics

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics holds all Prometheus metric descriptors for the gateway.
// Use New(reg) with a custom registry in tests; use Get() in production code.
type Metrics struct {
	RequestsTotal      *prometheus.CounterVec
	RequestDuration    *prometheus.HistogramVec
	RequestsInFlight   *prometheus.GaugeVec
	UpstreamHealth     *prometheus.GaugeVec
	CBState            *prometheus.GaugeVec
	RateLimitRejected  *prometheus.CounterVec
	AuthFailures       *prometheus.CounterVec
	CacheHits          *prometheus.CounterVec
	CacheMisses        *prometheus.CounterVec
	AITokens           *prometheus.CounterVec
	KafkaPublishErrors *prometheus.CounterVec
}

var (
	defaultOnce sync.Once
	defaultM    *Metrics
)

// New registers all gateway metrics with reg.
// Panics on duplicate registration — always pass prometheus.NewRegistry() in tests.
func New(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		RequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_requests_total",
			Help: "Total proxied requests.",
		}, []string{"method", "route", "upstream", "status_code", "tenant"}),

		RequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "gateway_request_duration_seconds",
			Help:    "End-to-end request latency in seconds.",
			Buckets: []float64{.001, .005, .025, .1, .5, 1, 5},
		}, []string{"method", "route", "upstream", "tenant"}),

		RequestsInFlight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gateway_requests_in_flight",
			Help: "Requests currently being processed by each upstream.",
		}, []string{"upstream"}),

		UpstreamHealth: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gateway_upstream_health",
			Help: "Upstream health: 1=healthy, 0=unhealthy.",
		}, []string{"upstream_id"}),

		CBState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gateway_circuit_breaker_state",
			Help: "Circuit breaker state: 0=closed, 1=open, 2=half-open.",
		}, []string{"upstream_id"}),

		RateLimitRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_ratelimit_rejected_total",
			Help: "Requests rejected by the rate limiter.",
		}, []string{"tenant", "route"}),

		AuthFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_auth_failures_total",
			Help: "Authentication failures by reason and HTTP method.",
		}, []string{"reason", "method"}),

		CacheHits: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_cache_hits_total",
			Help: "Redis cache hits by key type.",
		}, []string{"cache", "key_type"}),

		CacheMisses: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_cache_misses_total",
			Help: "Redis cache misses by key type.",
		}, []string{"cache", "key_type"}),

		AITokens: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_ai_tokens_total",
			Help: "AI token consumption by model, tenant, and token type.",
		}, []string{"model", "tenant", "type"}),

		KafkaPublishErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_kafka_publish_errors_total",
			Help: "Kafka publish errors by topic.",
		}, []string{"topic"}),
	}

	reg.MustRegister(
		m.RequestsTotal,
		m.RequestDuration,
		m.RequestsInFlight,
		m.UpstreamHealth,
		m.CBState,
		m.RateLimitRejected,
		m.AuthFailures,
		m.CacheHits,
		m.CacheMisses,
		m.AITokens,
		m.KafkaPublishErrors,
	)
	return m
}

// Get returns the process-wide singleton using prometheus.DefaultRegisterer.
// In tests, always use New(prometheus.NewRegistry()) to get an isolated instance.
func Get() *Metrics {
	defaultOnce.Do(func() { defaultM = New(prometheus.DefaultRegisterer) })
	return defaultM
}
