package proxy_test

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/gofiber/fiber/v2"

	"gateway/internal/proxy"
)

func newFiberApp(p *proxy.Proxy, upstreamURL string) *fiber.App {
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.All("/*", func(c *fiber.Ctx) error {
		return p.Forward(c, upstreamURL+c.Path())
	})
	return app
}

func doRequest(t *testing.T, app *fiber.App, method, path string, headers map[string]string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest(method, path, nil)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := app.Test(req, 5000)
	if err != nil {
		t.Fatalf("app.Test: %v", err)
	}
	return resp
}

// TestForward_StripsAuthHeaders verifies that Authorization and X-API-Key are
// never forwarded to the upstream, even when the client sends them.
func TestForward_StripsAuthHeaders(t *testing.T) {
	var (
		mu        sync.Mutex
		gotAuth   string
		gotAPIKey string
	)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotAuth = r.Header.Get("Authorization")
		gotAPIKey = r.Header.Get("X-API-Key")
		mu.Unlock()
		w.WriteHeader(200)
	}))
	defer upstream.Close()

	app := newFiberApp(proxy.New(), upstream.URL)
	doRequest(t, app, "GET", "/", map[string]string{
		"Authorization": "Bearer super-secret",
		"X-API-Key":     "apikey-123",
	})

	mu.Lock()
	defer mu.Unlock()
	if gotAuth != "" {
		t.Errorf("Authorization leaked to upstream: %q", gotAuth)
	}
	if gotAPIKey != "" {
		t.Errorf("X-API-Key leaked to upstream: %q", gotAPIKey)
	}
}

// TestForward_PropagatesRequestID verifies X-Request-ID is forwarded upstream.
func TestForward_PropagatesRequestID(t *testing.T) {
	var gotID string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotID = r.Header.Get("X-Request-ID")
		w.WriteHeader(200)
	}))
	defer upstream.Close()

	app := newFiberApp(proxy.New(), upstream.URL)
	doRequest(t, app, "GET", "/", map[string]string{"X-Request-ID": "trace-abc"})

	if gotID != "trace-abc" {
		t.Errorf("X-Request-ID: want trace-abc; got %q", gotID)
	}
}

// TestForward_ResponseBodyForwarded verifies the upstream response body reaches the client.
func TestForward_ResponseBodyForwarded(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		w.Write([]byte(`{"result":"ok"}`))
	}))
	defer upstream.Close()

	app := newFiberApp(proxy.New(), upstream.URL)
	resp := doRequest(t, app, "GET", "/", nil)

	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), "result") {
		t.Errorf("upstream body not forwarded: got %q", body)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Errorf("Content-Type not forwarded: got %q", ct)
	}
}

// TestForward_UnreachableUpstream_Returns502 verifies that a completely
// unreachable upstream produces a 502 after exhausting retries.
func TestForward_UnreachableUpstream_Returns502(t *testing.T) {
	// Use a port that is not listening.
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.All("/*", func(c *fiber.Ctx) error {
		return proxy.New().Forward(c, "http://127.0.0.1:19753/")
	})

	req, _ := http.NewRequest("GET", "/", nil)
	resp, err := app.Test(req, 10000) // allow time for 3 attempts
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != fiber.StatusBadGateway {
		t.Errorf("want 502; got %d", resp.StatusCode)
	}
}

// TestForward_RetryOnConnectionReset verifies the proxy retries on transport errors.
// The mock upstream closes the connection abruptly on the first request, then
// responds normally — the proxy should recover and return 200.
func TestForward_RetryOnConnectionReset(t *testing.T) {
	var callCount int64

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt64(&callCount, 1)
		if n == 1 {
			// Hijack and close the connection to simulate a reset.
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Error("server does not support hijacking")
				w.WriteHeader(500)
				return
			}
			conn, _, _ := hj.Hijack()
			conn.Close()
			return
		}
		w.WriteHeader(200)
		w.Write([]byte("ok"))
	}))
	defer upstream.Close()

	app := newFiberApp(proxy.New(), upstream.URL)
	resp := doRequest(t, app, "GET", "/retry-me", nil)

	if resp.StatusCode != 200 {
		t.Errorf("want 200 after retry; got %d", resp.StatusCode)
	}
	if c := atomic.LoadInt64(&callCount); c < 2 {
		t.Errorf("expected ≥2 upstream calls (for retry); got %d", c)
	}
}

// TestForward_StatusPassedThrough verifies non-2xx HTTP statuses are proxied as-is.
func TestForward_StatusPassedThrough(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(404)
	}))
	defer upstream.Close()

	app := newFiberApp(proxy.New(), upstream.URL)
	resp := doRequest(t, app, "GET", "/missing", nil)
	if resp.StatusCode != 404 {
		t.Errorf("want 404 passthrough; got %d", resp.StatusCode)
	}
}

// TestForward_PathRewriting verifies the path is passed verbatim to the upstream.
func TestForward_PathRewriting(t *testing.T) {
	var gotPath string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		w.WriteHeader(200)
	}))
	defer upstream.Close()

	app := newFiberApp(proxy.New(), upstream.URL)
	doRequest(t, app, "GET", "/api/v2/users", nil)

	if gotPath != "/api/v2/users" {
		t.Errorf("path: want /api/v2/users; got %q", gotPath)
	}
}

// TestForward_MaxRetriesExhausted verifies that after maxProxyRetries+1 failures
// the proxy gives up and returns 502, without retrying indefinitely.
func TestForward_MaxRetriesExhausted(t *testing.T) {
	var callCount int64

	// Every request closes the connection.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			atomic.AddInt64(&callCount, 1)
			conn.Close()
		}
	}()
	defer ln.Close()

	target := "http://" + ln.Addr().String() + "/"
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.All("/*", func(c *fiber.Ctx) error {
		return proxy.New().Forward(c, target)
	})

	req, _ := http.NewRequest("GET", "/", nil)
	resp, err := app.Test(req, 10000)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != fiber.StatusBadGateway {
		t.Errorf("want 502 after max retries; got %d", resp.StatusCode)
	}
	// maxProxyRetries = 2, so 3 total attempts (0, 1, 2).
	if c := atomic.LoadInt64(&callCount); c != 3 {
		t.Errorf("want 3 upstream attempts (initial + 2 retries); got %d", c)
	}
}
