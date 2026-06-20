package middleware

import (
	"net/http/httptest"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"gateway/internal/auth"
	"gateway/internal/metrics"
	"gateway/internal/models"
)

func newTestApp(m *metrics.Metrics, handler fiber.Handler) *fiber.App {
	app := fiber.New()
	app.Use(MetricsMiddleware(m))
	app.All("/*", handler)
	return app
}

func TestMetricsMiddleware_CountsRequest(t *testing.T) {
	m := metrics.New(prometheus.NewRegistry())
	app := newTestApp(m, func(c *fiber.Ctx) error { return c.SendStatus(200) })

	app.Test(httptest.NewRequest("GET", "/test", nil))

	if got := testutil.ToFloat64(m.RequestsTotal.WithLabelValues("GET", "", "", "200", "")); got != 1 {
		t.Errorf("requests_total = %v; want 1", got)
	}
}

func TestMetricsMiddleware_StatusCodeLabel(t *testing.T) {
	m := metrics.New(prometheus.NewRegistry())
	app := newTestApp(m, func(c *fiber.Ctx) error { return c.SendStatus(503) })

	app.Test(httptest.NewRequest("GET", "/down", nil))

	if got := testutil.ToFloat64(m.RequestsTotal.WithLabelValues("GET", "", "", "503", "")); got != 1 {
		t.Errorf("requests_total[503] = %v; want 1", got)
	}
}

func TestMetricsMiddleware_RouteFromLocals(t *testing.T) {
	m := metrics.New(prometheus.NewRegistry())
	app := fiber.New()
	app.Use(func(c *fiber.Ctx) error {
		c.Locals("route_config", &models.RouteConfig{
			Route: models.Route{PathPrefix: "/orders"},
		})
		return c.Next()
	})
	app.Use(MetricsMiddleware(m))
	app.Get("/*", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	app.Test(httptest.NewRequest("GET", "/orders/123", nil))

	if got := testutil.ToFloat64(m.RequestsTotal.WithLabelValues("GET", "/orders", "", "200", "")); got != 1 {
		t.Errorf("requests_total[route=/orders] = %v; want 1", got)
	}
}

func TestMetricsMiddleware_TenantFromClaims(t *testing.T) {
	m := metrics.New(prometheus.NewRegistry())
	app := fiber.New()
	app.Use(func(c *fiber.Ctx) error {
		c.Locals("claims", &auth.Claims{TenantID: "acme"})
		return c.Next()
	})
	app.Use(MetricsMiddleware(m))
	app.Get("/*", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	app.Test(httptest.NewRequest("GET", "/api", nil))

	if got := testutil.ToFloat64(m.RequestsTotal.WithLabelValues("GET", "", "", "200", "acme")); got != 1 {
		t.Errorf("requests_total[tenant=acme] = %v; want 1", got)
	}
}

func TestMetricsMiddleware_UpstreamFromLocals(t *testing.T) {
	m := metrics.New(prometheus.NewRegistry())
	app := newTestApp(m, func(c *fiber.Ctx) error {
		// dynamicProxy sets this before forwarding; simulate that here
		c.Locals("upstream_url", "http://svc:9000")
		return c.SendStatus(200)
	})

	app.Test(httptest.NewRequest("POST", "/anything", nil))

	if got := testutil.ToFloat64(m.RequestsTotal.WithLabelValues("POST", "", "http://svc:9000", "200", "")); got != 1 {
		t.Errorf("requests_total[upstream=http://svc:9000] = %v; want 1", got)
	}
}

func TestMetricsMiddleware_RecordsDuration(t *testing.T) {
	m := metrics.New(prometheus.NewRegistry())
	app := newTestApp(m, func(c *fiber.Ctx) error { return c.SendStatus(200) })

	app.Test(httptest.NewRequest("GET", "/latency", nil))

	// CollectAndCount returns the number of label-set observations (0 = no obs).
	if n := testutil.CollectAndCount(m.RequestDuration); n == 0 {
		t.Error("request_duration_seconds has no observations")
	}
}

func TestMetricsMiddleware_MultipleRequests(t *testing.T) {
	m := metrics.New(prometheus.NewRegistry())
	app := newTestApp(m, func(c *fiber.Ctx) error { return c.SendStatus(200) })

	for i := 0; i < 5; i++ {
		app.Test(httptest.NewRequest("GET", "/bulk", nil))
	}

	if got := testutil.ToFloat64(m.RequestsTotal.WithLabelValues("GET", "", "", "200", "")); got != 5 {
		t.Errorf("requests_total after 5 requests = %v; want 5", got)
	}
}

func TestMetricsMiddleware_PassesThroughHandlerError(t *testing.T) {
	m := metrics.New(prometheus.NewRegistry())
	app := fiber.New(fiber.Config{
		ErrorHandler: func(c *fiber.Ctx, err error) error {
			return c.Status(503).SendString(err.Error())
		},
	})
	app.Use(MetricsMiddleware(m))
	app.Get("/fail", func(c *fiber.Ctx) error {
		return fiber.NewError(503, "upstream down")
	})

	resp, _ := app.Test(httptest.NewRequest("GET", "/fail", nil))
	if resp.StatusCode != 503 {
		t.Fatalf("status = %d; want 503", resp.StatusCode)
	}

	if got := testutil.ToFloat64(m.RequestsTotal.WithLabelValues("GET", "", "", "503", "")); got != 1 {
		t.Errorf("requests_total[503] = %v; want 1", got)
	}
}
