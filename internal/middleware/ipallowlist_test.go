package middleware_test

import (
	"io"
	"net/http"
	"testing"

	"github.com/gofiber/fiber/v2"

	"gateway/internal/middleware"
	"gateway/internal/models"
)

func newTestApp() *fiber.App {
	return fiber.New(fiber.Config{DisableStartupMessage: true})
}

func doGet(t *testing.T, app *fiber.App, path string, headers map[string]string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest("GET", path, nil)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := app.Test(req, 3000)
	if err != nil {
		t.Fatalf("app.Test: %v", err)
	}
	return resp
}

func TestIPAllowList_NoRouteConfig_PassThrough(t *testing.T) {
	app := newTestApp()
	app.Use(middleware.IPAllowList())
	app.Get("/", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	resp := doGet(t, app, "/", nil)
	if resp.StatusCode != 200 {
		t.Errorf("want 200; got %d", resp.StatusCode)
	}
}

func TestIPAllowList_EmptyAllowedCIDRs_PassThrough(t *testing.T) {
	app := newTestApp()
	app.Use(func(c *fiber.Ctx) error {
		c.Locals("route_config", &models.RouteConfig{})
		return c.Next()
	})
	app.Use(middleware.IPAllowList())
	app.Get("/", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	resp := doGet(t, app, "/", nil)
	if resp.StatusCode != 200 {
		t.Errorf("want 200; got %d", resp.StatusCode)
	}
}

func TestIPAllowList_LoopbackInRange_Passes(t *testing.T) {
	app := newTestApp()
	app.Use(func(c *fiber.Ctx) error {
		c.Locals("route_config", &models.RouteConfig{
			Route: models.Route{AllowedCIDRs: []string{"127.0.0.0/8"}},
		})
		return c.Next()
	})
	app.Use(middleware.IPAllowList())
	app.Get("/", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	// Fiber's app.Test() uses 0.0.0.0 as IP; use X-Forwarded-For to control it.
	resp := doGet(t, app, "/", map[string]string{"X-Forwarded-For": "127.0.0.1"})
	if resp.StatusCode != 200 {
		t.Errorf("want 200 for 127.0.0.1 in 127.0.0.0/8; got %d", resp.StatusCode)
	}
}

func TestIPAllowList_IPOutsideRange_Returns403(t *testing.T) {
	app := newTestApp()
	app.Use(func(c *fiber.Ctx) error {
		c.Locals("route_config", &models.RouteConfig{
			Route: models.Route{AllowedCIDRs: []string{"10.0.0.0/8"}},
		})
		return c.Next()
	})
	app.Use(middleware.IPAllowList())
	app.Get("/", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	resp := doGet(t, app, "/", map[string]string{"X-Forwarded-For": "192.168.100.5"})
	if resp.StatusCode != fiber.StatusForbidden {
		t.Errorf("want 403; got %d", resp.StatusCode)
	}
}

func TestIPAllowList_XForwardedFor_UsesFirstIP(t *testing.T) {
	app := newTestApp()
	app.Use(func(c *fiber.Ctx) error {
		c.Locals("route_config", &models.RouteConfig{
			Route: models.Route{AllowedCIDRs: []string{"10.0.0.0/8"}},
		})
		return c.Next()
	})
	app.Use(middleware.IPAllowList())
	app.Get("/", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	resp := doGet(t, app, "/", map[string]string{"X-Forwarded-For": "10.20.30.40, 172.16.0.1"})
	if resp.StatusCode != 200 {
		t.Errorf("want 200 for first IP 10.20.30.40 in 10.0.0.0/8; got %d", resp.StatusCode)
	}
}

func TestIPAllowList_XRealIP_Preferred(t *testing.T) {
	app := newTestApp()
	app.Use(func(c *fiber.Ctx) error {
		c.Locals("route_config", &models.RouteConfig{
			Route: models.Route{AllowedCIDRs: []string{"10.0.0.0/8"}},
		})
		return c.Next()
	})
	app.Use(middleware.IPAllowList())
	app.Get("/", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	resp := doGet(t, app, "/", map[string]string{
		"X-Real-IP":       "10.5.5.5",
		"X-Forwarded-For": "192.168.1.1",
	})
	if resp.StatusCode != 200 {
		t.Errorf("want 200: X-Real-IP (10.5.5.5) should be preferred; got %d", resp.StatusCode)
	}
}

func TestIPAllowList_InvalidCIDR_Skipped(t *testing.T) {
	app := newTestApp()
	app.Use(func(c *fiber.Ctx) error {
		c.Locals("route_config", &models.RouteConfig{
			Route: models.Route{AllowedCIDRs: []string{"not-a-cidr", "10.0.0.0/8"}},
		})
		return c.Next()
	})
	app.Use(middleware.IPAllowList())
	app.Get("/", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	resp := doGet(t, app, "/", map[string]string{"X-Forwarded-For": "10.1.2.3"})
	if resp.StatusCode != 200 {
		t.Errorf("invalid CIDR should be skipped; want 200; got %d", resp.StatusCode)
	}
}

func TestSecureHeaders_SetOnResponse(t *testing.T) {
	app := newTestApp()
	app.Use(middleware.SecureHeaders())
	app.Get("/", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	resp := doGet(t, app, "/", nil)
	io.Copy(io.Discard, resp.Body)

	cases := map[string]string{
		"X-Content-Type-Options": "nosniff",
		"X-Frame-Options":        "DENY",
		"X-XSS-Protection":       "1; mode=block",
	}
	for h, want := range cases {
		if got := resp.Header.Get(h); got != want {
			t.Errorf("%s: want %q; got %q", h, want, got)
		}
	}
}

func TestSecureHeaders_SetEvenOnError(t *testing.T) {
	app := newTestApp()
	app.Use(middleware.SecureHeaders())
	app.Get("/", func(c *fiber.Ctx) error {
		return fiber.NewError(fiber.StatusInternalServerError, "boom")
	})

	resp := doGet(t, app, "/", nil)
	io.Copy(io.Discard, resp.Body)

	if got := resp.Header.Get("X-Content-Type-Options"); got != "nosniff" {
		t.Errorf("X-Content-Type-Options on error: want nosniff; got %q", got)
	}
}
