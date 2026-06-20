package bench

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/gofiber/fiber/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"gateway/internal/metrics"
	"gateway/internal/middleware"
	"gateway/internal/models"
	"gateway/internal/proxy"
)

var benchRouteConfig = models.RouteConfig{
	Route: models.Route{AllowedCIDRs: []string{"10.0.0.0/8", "192.168.0.0/16"}},
}

func buildHotPathApp(upstream *httptest.Server) *fiber.App {
	m := metrics.New(prometheus.NewRegistry())
	p := proxy.New()

	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.Use(middleware.RequestID())
	app.Use(middleware.SecureHeaders())
	app.Use(middleware.MetricsMiddleware(m))
	app.All("/*", func(c *fiber.Ctx) error {
		return p.Forward(c, upstream.URL)
	})
	return app
}

func buildRateLimitApp(rdb *redis.Client, m *metrics.Metrics) *fiber.App {
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.Use(middleware.RequestID())
	app.Use(middleware.RateLimit(rdb, nil, m))
	app.All("/*", func(c *fiber.Ctx) error { return c.SendStatus(200) })
	return app
}

// BenchmarkHotPath measures end-to-end latency through the full middleware stack
// to a no-op upstream. Target: P99 < 2 ms at low concurrency.
func BenchmarkHotPath(b *testing.B) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
	}))
	defer upstream.Close()

	app := buildHotPathApp(upstream)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		req, _ := http.NewRequest("GET", "/bench", nil)
		req.Header.Set("X-Tenant-ID", "bench-tenant")
		for pb.Next() {
			if _, err := app.Test(req, 5000); err != nil {
				b.Error(err)
			}
		}
	})
}

// BenchmarkHotPath_Sequential is the non-parallel version for P99 measurement.
func BenchmarkHotPath_Sequential(b *testing.B) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
	}))
	defer upstream.Close()

	app := buildHotPathApp(upstream)
	req, _ := http.NewRequest("GET", "/bench", nil)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := app.Test(req, 5000); err != nil {
			b.Error(err)
		}
	}
}

// BenchmarkRateLimitHit measures the overhead of the rate-limit middleware
// (Redis sliding-window check) per request.
func BenchmarkRateLimitHit(b *testing.B) {
	mr, err := miniredis.Run()
	if err != nil {
		b.Fatal(err)
	}
	defer mr.Close()

	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	m := metrics.New(prometheus.NewRegistry())
	app := buildRateLimitApp(rdb, m)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		req, _ := http.NewRequest("GET", "/api/resource", nil)
		req.Header.Set("X-Tenant-ID", "bench-tenant")
		for pb.Next() {
			if _, err := app.Test(req, 3000); err != nil {
				b.Error(err)
			}
		}
	})
}

// BenchmarkIPAllowList measures overhead of the CIDR-check middleware.
func BenchmarkIPAllowList(b *testing.B) {
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.Use(func(c *fiber.Ctx) error {
		c.Locals("route_config", &benchRouteConfig)
		return c.Next()
	})
	app.Use(middleware.IPAllowList())
	app.All("/*", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		req, _ := http.NewRequest("GET", "/", nil)
		req.Header.Set("X-Forwarded-For", "10.0.1.5")
		for pb.Next() {
			if _, err := app.Test(req, 3000); err != nil {
				b.Error(err)
			}
		}
	})
}
