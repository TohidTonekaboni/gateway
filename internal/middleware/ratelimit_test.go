package middleware

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gofiber/fiber/v2"
	"github.com/redis/go-redis/v9"

	"gateway/internal/models"
	"gateway/pkg/xhash"
)

func newTestRedis(t *testing.T) (*redis.Client, *miniredis.Miniredis) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mr.Close)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { rdb.Close() })
	return rdb, mr
}

func makeFakeJWT(tenantID string) string {
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256"}`))
	payloadJSON, _ := json.Marshal(map[string]string{"tenant_id": tenantID})
	payload := base64.RawURLEncoding.EncodeToString(payloadJSON)
	return header + "." + payload + ".fakesig"
}

func captureHint(req *http.Request) string {
	var hint string
	app := fiber.New()
	app.Get("/test", func(c *fiber.Ctx) error {
		hint = extractTenantHint(c)
		return c.SendStatus(200)
	})
	app.Test(req) //nolint:errcheck
	return hint
}

// ── extractTenantHint ────────────────────────────────────────────────────────

func TestExtractTenantHint_FromJWT(t *testing.T) {
	token := makeFakeJWT("mytenant")
	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	if hint := captureHint(req); hint != "mytenant" {
		t.Errorf("extractTenantHint() = %q; want mytenant", hint)
	}
}

func TestExtractTenantHint_FromAPIKey(t *testing.T) {
	apiKey := "my-secret-api-key"
	expected := xhash.Hash(apiKey)[:16]
	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("X-API-Key", apiKey)
	if hint := captureHint(req); hint != expected {
		t.Errorf("extractTenantHint() = %q; want %q", captureHint(req), expected)
	}
}

func TestExtractTenantHint_FallbackToIP(t *testing.T) {
	req := httptest.NewRequest("GET", "/test", nil)
	if hint := captureHint(req); hint == "" {
		t.Error("extractTenantHint() returned empty string; expected client IP")
	}
}

func TestExtractTenantHint_JWT_MissingTenantID_FallsBackToIP(t *testing.T) {
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256"}`))
	payloadJSON, _ := json.Marshal(map[string]string{"sub": "user1"})
	payload := base64.RawURLEncoding.EncodeToString(payloadJSON)
	token := header + "." + payload + ".fakesig"
	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	if hint := captureHint(req); hint == "" {
		t.Error("extractTenantHint() returned empty string; expected IP fallback")
	}
}

// ── rlIncr ───────────────────────────────────────────────────────────────────

func TestRLIncr(t *testing.T) {
	rdb, mr := newTestRedis(t)
	ctx := context.Background()
	key := "test:rl:incr"

	n1, err := rlIncr(ctx, rdb, key)
	if err != nil {
		t.Fatal(err)
	}
	if n1 != 1 {
		t.Errorf("first rlIncr = %d; want 1", n1)
	}
	n2, _ := rlIncr(ctx, rdb, key)
	if n2 != 2 {
		t.Errorf("second rlIncr = %d; want 2", n2)
	}
	mr.FastForward(3 * time.Second)
	n3, _ := rlIncr(ctx, rdb, key)
	if n3 != 1 {
		t.Errorf("after TTL rlIncr = %d; want 1 (fresh window)", n3)
	}
}

// ── RateLimit middleware ──────────────────────────────────────────────────────

func newRLApp(rdb *redis.Client, cfg *models.RouteConfig) *fiber.App {
	app := fiber.New()
	app.Use(func(c *fiber.Ctx) error {
		c.Locals("route_config", cfg)
		return c.Next()
	})
	app.Use(RateLimit(rdb, nil, nil))
	app.Get("/*", func(c *fiber.Ctx) error { return c.SendStatus(200) })
	return app
}

func testRouteConfig(limit int) *models.RouteConfig {
	return &models.RouteConfig{
		Route: models.Route{ID: "route-test", RateLimitRPM: limit},
	}
}

func TestRateLimit_AllowedRequests(t *testing.T) {
	rdb, _ := newTestRedis(t)
	app := newRLApp(rdb, testRouteConfig(5))
	for i := 1; i <= 5; i++ {
		resp, err := app.Test(httptest.NewRequest("GET", "/test", nil))
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != 200 {
			t.Errorf("request %d: status = %d; want 200", i, resp.StatusCode)
		}
	}
}

func TestRateLimit_ExceedLimit_Returns429(t *testing.T) {
	rdb, _ := newTestRedis(t)
	app := newRLApp(rdb, testRouteConfig(3))
	var lastStatus int
	for i := 0; i < 5; i++ {
		resp, _ := app.Test(httptest.NewRequest("GET", "/test", nil))
		lastStatus = resp.StatusCode
	}
	if lastStatus != 429 {
		t.Errorf("last status = %d; want 429", lastStatus)
	}
}

func TestRateLimit_RetryAfterHeader(t *testing.T) {
	rdb, _ := newTestRedis(t)
	app := newRLApp(rdb, testRouteConfig(1))
	app.Test(httptest.NewRequest("GET", "/test", nil)) //nolint:errcheck
	resp, err := app.Test(httptest.NewRequest("GET", "/test", nil))
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 429 {
		t.Fatalf("status = %d; want 429", resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") != "1" {
		t.Errorf("Retry-After = %q; want 1", resp.Header.Get("Retry-After"))
	}
	if resp.Header.Get("X-RateLimit-Remaining") != "0" {
		t.Errorf("X-RateLimit-Remaining = %q; want 0", resp.Header.Get("X-RateLimit-Remaining"))
	}
}

func TestRateLimit_XRateLimitLimitHeader(t *testing.T) {
	rdb, _ := newTestRedis(t)
	app := newRLApp(rdb, testRouteConfig(10))
	resp, _ := app.Test(httptest.NewRequest("GET", "/test", nil))
	if resp.Header.Get("X-RateLimit-Limit") != "10" {
		t.Errorf("X-RateLimit-Limit = %q; want 10", resp.Header.Get("X-RateLimit-Limit"))
	}
}

func TestRateLimit_ZeroLimit_NoRateLimiting(t *testing.T) {
	rdb, _ := newTestRedis(t)
	app := newRLApp(rdb, testRouteConfig(0))
	for i := 1; i <= 20; i++ {
		resp, _ := app.Test(httptest.NewRequest("GET", "/test", nil))
		if resp.StatusCode != 200 {
			t.Errorf("request %d: status = %d; want 200 (limit=0 means unlimited)", i, resp.StatusCode)
			return
		}
	}
}

func TestRateLimit_SkipsHealthz(t *testing.T) {
	rdb, _ := newTestRedis(t)
	app := fiber.New()
	app.Use(RateLimit(rdb, nil, nil))
	app.Get("/healthz", func(c *fiber.Ctx) error { return c.SendStatus(200) })
	for i := 0; i < 10; i++ {
		resp, _ := app.Test(httptest.NewRequest("GET", "/healthz", nil))
		if resp.StatusCode != 200 {
			t.Errorf("request %d: /healthz status = %d; want 200", i+1, resp.StatusCode)
		}
	}
}

func TestRateLimit_SkipsAdmin(t *testing.T) {
	rdb, _ := newTestRedis(t)
	app := fiber.New()
	app.Use(RateLimit(rdb, nil, nil))
	app.Get("/admin/services", func(c *fiber.Ctx) error { return c.SendStatus(200) })
	for i := 0; i < 10; i++ {
		resp, _ := app.Test(httptest.NewRequest("GET", "/admin/services", nil))
		if resp.StatusCode != 200 {
			t.Errorf("request %d: /admin/services status = %d; want 200", i+1, resp.StatusCode)
		}
	}
}

func TestRateLimit_WindowReset(t *testing.T) {
	rdb, mr := newTestRedis(t)
	app := newRLApp(rdb, testRouteConfig(2))
	for i := 0; i < 3; i++ {
		app.Test(httptest.NewRequest("GET", "/test", nil)) //nolint:errcheck
	}
	resp, _ := app.Test(httptest.NewRequest("GET", "/test", nil))
	if resp.StatusCode != 429 {
		t.Fatalf("should be rate-limited before window reset; status = %d", resp.StatusCode)
	}
	mr.FastForward(3 * time.Second)
	resp, _ = app.Test(httptest.NewRequest("GET", "/test", nil))
	if resp.StatusCode != 200 {
		t.Errorf("after window reset: status = %d; want 200", resp.StatusCode)
	}
}

func TestRateLimit_DifferentTenants_IndependentCounters(t *testing.T) {
	rdb, _ := newTestRedis(t)
	app := newRLApp(rdb, testRouteConfig(2))
	tenant1Token := makeFakeJWT("tenant-one")
	tenant2Token := makeFakeJWT("tenant-two")
	for i, token := range []string{tenant1Token, tenant2Token} {
		for req := 1; req <= 2; req++ {
			r := httptest.NewRequest("GET", "/test", nil)
			r.Header.Set("Authorization", fmt.Sprintf("Bearer %s", token))
			resp, _ := app.Test(r)
			if resp.StatusCode != 200 {
				t.Errorf("tenant %d request %d: status = %d; want 200", i+1, req, resp.StatusCode)
			}
		}
	}
}
