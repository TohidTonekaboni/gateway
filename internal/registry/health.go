package registry

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"gateway/internal/metrics"
)

type HealthChecker struct {
	reg      *Registry
	interval time.Duration
	client   *http.Client
	log      *zap.Logger
	metrics  *metrics.Metrics
}

func NewHealthChecker(reg *Registry, interval time.Duration, log *zap.Logger, m *metrics.Metrics) *HealthChecker {
	return &HealthChecker{
		reg:      reg,
		interval: interval,
		client:   &http.Client{Timeout: 5 * time.Second},
		log:      log,
		metrics:  m,
	}
}

func (h *HealthChecker) Start(ctx context.Context) {
	go h.run(ctx)
}

func (h *HealthChecker) run(ctx context.Context) {
	h.probe(ctx)
	ticker := time.NewTicker(h.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.probe(ctx)
		}
	}
}

type upstreamRow struct {
	id              string
	url             string
	healthCheckPath string
	wasHealthy      bool
}

func (h *HealthChecker) probe(ctx context.Context) {
	rows, err := h.reg.db.Query(ctx,
		`SELECT id, url, health_check_path, is_healthy FROM upstreams`)
	if err != nil {
		h.log.Error("health check: query upstreams", zap.Error(err))
		return
	}
	defer rows.Close()

	var ups []upstreamRow
	for rows.Next() {
		var u upstreamRow
		if err := rows.Scan(&u.id, &u.url, &u.healthCheckPath, &u.wasHealthy); err != nil {
			h.log.Warn("health check: scan upstream", zap.Error(err))
			continue
		}
		ups = append(ups, u)
	}
	if err := rows.Err(); err != nil {
		h.log.Error("health check: rows error", zap.Error(err))
		return
	}

	var wg sync.WaitGroup
	for _, u := range ups {
		u := u
		wg.Add(1)
		go func() {
			defer wg.Done()
			h.checkOne(ctx, u)
		}()
	}
	wg.Wait()
}

func (h *HealthChecker) checkOne(ctx context.Context, u upstreamRow) {
	checkURL := strings.TrimRight(u.url, "/") + u.healthCheckPath

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, checkURL, nil)
	if err != nil {
		if u.wasHealthy {
			_ = h.reg.UpdateUpstreamHealth(ctx, u.id, false)
			h.setHealthGauge(u.id, false)
			h.log.Info("upstream marked unhealthy (bad check URL)",
				zap.String("id", u.id), zap.String("url", checkURL))
		}
		return
	}

	resp, err := h.client.Do(req)
	isHealthy := err == nil && resp != nil && resp.StatusCode < 500
	if resp != nil {
		resp.Body.Close()
	}

	// Always update the gauge so Prometheus reflects current state after restart.
	h.setHealthGauge(u.id, isHealthy)

	if isHealthy != u.wasHealthy {
		_ = h.reg.UpdateUpstreamHealth(ctx, u.id, isHealthy)
		h.log.Info("upstream health changed",
			zap.String("id", u.id),
			zap.String("url", u.url),
			zap.Bool("healthy", isHealthy),
		)
	}
}

func (h *HealthChecker) setHealthGauge(upstreamID string, healthy bool) {
	if h.metrics == nil {
		return
	}
	v := float64(0)
	if healthy {
		v = 1
	}
	h.metrics.UpstreamHealth.WithLabelValues(upstreamID).Set(v)
}
