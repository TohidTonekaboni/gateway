package middleware

import (
	"strconv"
	"time"

	"github.com/gofiber/fiber/v2"

	"gateway/internal/auth"
	"gateway/internal/metrics"
	"gateway/internal/models"
)

// MetricsMiddleware is position 8 in the pipeline. It times the full request
// chain (including proxy) and records gateway_requests_total and
// gateway_request_duration_seconds after the response is committed.
//
// gateway_requests_in_flight is managed inside dynamicProxy because the
// upstream label is not known until the load balancer selects a target.
func MetricsMiddleware(m *metrics.Metrics) fiber.Handler {
	return func(c *fiber.Ctx) error {
		start := time.Now()
		err := c.Next()
		dur := time.Since(start)

		route, upstream, tenant := requestLabels(c)
		status := strconv.Itoa(c.Response().StatusCode())

		m.RequestsTotal.
			WithLabelValues(c.Method(), route, upstream, status, tenant).
			Inc()
		m.RequestDuration.
			WithLabelValues(c.Method(), route, upstream, tenant).
			Observe(dur.Seconds())

		return err
	}
}

// requestLabels reads post-request context set by earlier middleware and by
// dynamicProxy (upstream_url is stored in locals before the proxy call).
func requestLabels(c *fiber.Ctx) (route, upstream, tenant string) {
	if v := c.Locals("route_config"); v != nil {
		if rc, ok := v.(*models.RouteConfig); ok {
			route = rc.PathPrefix
		}
	}
	if v := c.Locals("upstream_url"); v != nil {
		if s, ok := v.(string); ok {
			upstream = s
		}
	}
	if v := c.Locals("claims"); v != nil {
		if cl, ok := v.(*auth.Claims); ok {
			tenant = cl.TenantID
		}
	}
	return
}
