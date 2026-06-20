package integration
package integration

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gofiber/fiber/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/sony/gobreaker"

	"gateway/internal/circuitbreaker"
	"gateway/internal/metrics"
	"gateway/internal/middleware"
	"gateway/internal/models"
	"gateway/internal/proxy"
)

func newRedis(t *testing.T) *redis.Client {
	t.Helper()
	mr := miniredis.RunT(t)
	return redis.NewClient(&redis.Options{Addr: mr.Addr()})
}

func newMetrics(t *testing.T) *metrics.Metrics {
	t.Helper()
	return metrics.New(prometheus.NewRegistry())
}

// ── Request ID ────────────────────────────────────────────────────────────────

func TestRequestID_InjectedIntoResponse(t *testing.T) {
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.Use(middleware.RequestID())
	app.Get("/", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	req, _ := http.NewRequest("GET", "/", nil)
	resp, err := app.Test(req, 3000)
	if err != nil {
		t.Fatal(err)
	}
	if id := resp.Header.Get("X-Request-ID"); id == "" {
		t.Error("X-Request-ID header missing from response")
	}
}

func TestRequestID_ClientIDPreserved(t *testing.T) {
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.Use(middleware.RequestID())
	app.Get("/", func(c *fiber.Ctx) error {
		return c.SendString(c.Locals("request_id").(string))
	})

	req, _ := http.NewRequest("GET", "/", nil)
	req.Header.Set("X-Request-ID", "client-provided-id")
	resp, _ := app.Test(req, 3000)
	body, _ := io.ReadAll(resp.Body)
	if string(body) != "client-provided-id" {
		t.Errorf("client request ID not preserved: got %q", body)
	}
}

// ── Body size limit ───────────────────────────────────────────────────────────

func TestBodySizeLimit_SmallBodyAccepted(t *testing.T) {
	const limit = 64 * 1024
	app := fiber.New(fiber.Config{DisableStartupMessage: true, BodyLimit: limit})
	app.Post("/", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	body := bytes.Repeat([]byte("x"), limit-512)
	req, _ := http.NewRequest("POST", "/", bytes.NewReader(body))
	resp, err := app.Test(req, 3000)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 200 {
		t.Errorf("body within limit: want 200; got %d", resp.StatusCode)
	}
}

func TestBodySizeLimit_OversizedBodyRejected(t *testing.T) {
	const limit = 64 * 1024
	app := fiber.New(fiber.Config{DisableStartupMessage: true, BodyLimit: limit})
	app.Post("/", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	body := bytes.Repeat([]byte("x"), limit+1)
	req, _ := http.NewRequest("POST", "/", bytes.NewReader(body))
	resp, err := app.Test(req, 3000)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != fiber.StatusRequestEntityTooLarge {
		t.Errorf("oversized body: want 413; got %d", resp.StatusCode)
	}
}

// ── Path length guard ─────────────────────────────────────────────────────────

func TestPathLengthGuard_LongPathRejected(t *testing.T) {
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.Use(func(c *fiber.Ctx) error {
		if len(c.Path()) > 2048 {
			return fiber.NewError(fiber.StatusRequestURITooLong, "path too long")
		}
		return c.Next()
	})
	app.Get("/*", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	longPath := "/" + strings.Repeat("a", 2049)
	req, _ := http.NewRequest("GET", longPath, nil)
	resp, err := app.Test(req, 3000)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != fiber.StatusRequestURITooLong {
		t.Errorf("want 414; got %d", resp.StatusCode)
	}
}

// ── Secure headers ────────────────────────────────────────────────────────────

func TestSecureHeaders_PresentOnSuccess(t *testing.T) {
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.Use(middleware.SecureHeaders())
	app.Get("/", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	req, _ := http.NewRequest("GET", "/", nil)
	resp, err := app.Test(req, 3000)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)

	want := map[string]string{
		"X-Content-Type-Options": "nosniff",
		"X-Frame-Options":        "DENY",
	}
	for h, v := range want {
		if got := resp.Header.Get(h); got != v {
			t.Errorf("%s: want %q; got %q", h, v, got)
		}
	}
}

// ── IP allowlist ──────────────────────────────────────────────────────────────

func TestIPAllowList_BlockedIP_Returns403(t *testing.T) {
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.Use(func(c *fiber.Ctx) error {
		c.Locals("route_config", &models.RouteConfig{
			Route: models.Route{AllowedCIDRs: []string{"10.0.0.0/8"}},
		})
		return c.Next()
	})
	app.Use(middleware.IPAllowList())
	app.Get("/", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	req, _ := http.NewRequest("GET", "/", nil)
	req.Header.Set("X-Forwarded-For", "172.16.0.1")
	resp, err := app.Test(req, 3000)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != fiber.StatusForbidden {
		t.Errorf("want 403; got %d", resp.StatusCode)
	}
}

func TestIPAllowList_AllowedIP_Passes(t *testing.T) {
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.Use(func(c *fiber.Ctx) error {
		c.Locals("route_config", &models.RouteConfig{
			Route: models.Route{AllowedCIDRs: []string{"10.0.0.0/8"}},
		})
		return c.Next()
	})
	app.Use(middleware.IPAllowList())
	app.Get("/", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	req, _ := http.NewRequest("GET", "/", nil)
	req.Header.Set("X-Forwarded-For", "10.99.1.2")
	resp, err := app.Test(req, 3000)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 200 {
		t.Errorf("want 200; got %d", resp.StatusCode)
	}
}

// ── End-to-end proxy ──────────────────────────────────────────────────────────

func TestProxy_ForwardsRequestAndResponse(t *testing.T) {
	var (
		mu        sync.Mutex
		gotMethod string
		gotAuth   string
		gotAPIKey string
		gotReqID  string
	)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotMethod = r.Method
		gotAuth = r.Header.Get("Authorization")
		gotAPIKey = r.Header.Get("X-API-Key")
		gotReqID = r.Header.Get("X-Request-ID")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(201)
		w.Write([]byte(`{"id":"123"}`))
	}))
	defer upstream.Close()

	p := proxy.New()
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.Use(middleware.RequestID())
	app.Use(middleware.SecureHeaders())
	app.All("/*", func(c *fiber.Ctx) error {
		return p.Forward(c, upstream.URL+c.Path())
	})

	req, _ := http.NewRequest("POST", "/items", strings.NewReader(`{"name":"x"}`))
	req.Header.Set("Authorization", "Bearer client-secret")
	req.Header.Set("X-API-Key", "secret-key")
	req.Header.Set("X-Request-ID", "integration-req-1")

	resp, err := app.Test(req, 5000)
	if err != nil {
		t.Fatal(err)
	}

	if resp.StatusCode != 201 {
		t.Errorf("status: want 201; got %d", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), "123") {
		t.Errorf("body not forwarded: got %q", body)
	}

	mu.Lock()
	defer mu.Unlock()
	if gotMethod != "POST" {
		t.Errorf("method: want POST; got %s", gotMethod)
	}
	if gotAuth != "" {
		t.Errorf("Authorization leaked: %q", gotAuth)
	}
	if gotAPIKey != "" {
		t.Errorf("X-API-Key leaked: %q", gotAPIKey)
	}
	if gotReqID != "integration-req-1" {
		t.Errorf("X-Request-ID not propagated: got %q", gotReqID)
	}
	if ct := resp.Header.Get("X-Content-Type-Options"); ct != "nosniff" {
		t.Errorf("secure header missing: got %q", ct)
	}
}

// ── Circuit breaker ───────────────────────────────────────────────────────────

func TestCircuitBreaker_OpensAfterThreshold(t *testing.T) {
	var callCount int64

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&callCount, 1)
		// Always close connection to trigger transport error.
		hj := w.(http.Hijacker)
		conn, _, _ := hj.Hijack()
		conn.Close()
	}))
	defer upstream.Close()

	rdb := newRedis(t)
	m := newMetrics(t)
	// Threshold = 3: CB opens after 3 consecutive failures.
	cbMgr := circuitbreaker.NewManager(rdb, 3, 500*time.Millisecond, m)
	p := proxy.New()

	const upstreamID = "integration-upstream"
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.All("/*", func(c *fiber.Ctx) error {
		if cbMgr.IsOpen(upstreamID) {
			return fiber.NewError(fiber.StatusServiceUnavailable, "circuit open")
		}
		cbErr := cbMgr.Execute(upstreamID, func() error {
			return p.Forward(c, upstream.URL)
		})
		if errors.Is(cbErr, gobreaker.ErrOpenState) || errors.Is(cbErr, gobreaker.ErrTooManyRequests) {
			return fiber.NewError(fiber.StatusServiceUnavailable, "circuit open")
		}
		return cbErr
	})

	// Drive 4 failures to open the CB (threshold=3 means 3 failures open it,
	// 4th request may hit ErrOpenState or ErrTooManyRequests).
	for i := 0; i < 4; i++ {
		req, _ := http.NewRequest("GET", "/", nil)
		app.Test(req, 2000)
	}

	countBeforeCheck := atomic.LoadInt64(&callCount)

	// After CB is open, the upstream should NOT be called.
	req, _ := http.NewRequest("GET", "/", nil)
	resp, err := app.Test(req, 2000)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != fiber.StatusServiceUnavailable {
		t.Errorf("want 503 (CB open); got %d", resp.StatusCode)
	}

	countAfterCheck := atomic.LoadInt64(&callCount)
	if countAfterCheck > countBeforeCheck {
		t.Errorf("upstream called while CB is open (was %d, now %d)",
			countBeforeCheck, countAfterCheck)
	}
}
