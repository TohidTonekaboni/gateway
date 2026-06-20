package middleware

import (
	"net/http/httptest"
	"testing"

	"github.com/gofiber/fiber/v2"

	"gateway/internal/auth"
	"gateway/internal/models"
)

// ── hasScope ─────────────────────────────────────────────────────────────────

func TestHasScope(t *testing.T) {
	cases := []struct {
		granted  []string
		required string
		want     bool
	}{
		{[]string{"read"}, "read", true},
		{[]string{"write"}, "read", false},
		{[]string{"orders:*"}, "orders:read", true},
		{[]string{"orders:*"}, "orders:write", true},
		{[]string{"orders:read"}, "orders:write", false},
		{[]string{}, "read", false},
		{[]string{"admin:*"}, "admin:manage", true},
		{[]string{"foo:*"}, "foobar:read", false}, // prefix must match exactly up to ":"
	}
	for _, tc := range cases {
		got := hasScope(tc.granted, tc.required)
		if got != tc.want {
			t.Errorf("hasScope(%v, %q) = %v; want %v", tc.granted, tc.required, got, tc.want)
		}
	}
}

func TestHasAdminScope(t *testing.T) {
	cases := []struct {
		scopes []string
		want   bool
	}{
		{[]string{"admin:*"}, true},
		{[]string{"admin:read"}, true},
		{[]string{"admin:write"}, true},
		{[]string{"user:read"}, false},
		{[]string{}, false},
		{[]string{"notadmin:read"}, false},
	}
	for _, tc := range cases {
		got := hasAdminScope(tc.scopes)
		if got != tc.want {
			t.Errorf("hasAdminScope(%v) = %v; want %v", tc.scopes, got, tc.want)
		}
	}
}

// ── Authorize middleware ──────────────────────────────────────────────────────

func withClaims(c *auth.Claims) fiber.Handler {
	return func(ctx *fiber.Ctx) error {
		ctx.Locals("claims", c)
		return ctx.Next()
	}
}

func withRouteConfig(cfg *models.RouteConfig) fiber.Handler {
	return func(ctx *fiber.Ctx) error {
		ctx.Locals("route_config", cfg)
		return ctx.Next()
	}
}

func TestAuthorize_NilClaims_PassesThrough(t *testing.T) {
	app := fiber.New()
	app.Use(Authorize())
	app.Get("/test", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	req := httptest.NewRequest("GET", "/test", nil)
	resp, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 200 {
		t.Errorf("status = %d; want 200", resp.StatusCode)
	}
}

func TestAuthorize_Admin_WithAdminScope(t *testing.T) {
	app := fiber.New()
	app.Use(withClaims(&auth.Claims{Scopes: []string{"admin:*"}}))
	app.Use(Authorize())
	app.Get("/admin/services", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	req := httptest.NewRequest("GET", "/admin/services", nil)
	resp, _ := app.Test(req)
	if resp.StatusCode != 200 {
		t.Errorf("status = %d; want 200", resp.StatusCode)
	}
}

func TestAuthorize_Admin_WithoutAdminScope_Returns403(t *testing.T) {
	app := fiber.New()
	app.Use(withClaims(&auth.Claims{Scopes: []string{"read"}}))
	app.Use(Authorize())
	app.Get("/admin/services", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	req := httptest.NewRequest("GET", "/admin/services", nil)
	resp, _ := app.Test(req)
	if resp.StatusCode != 403 {
		t.Errorf("status = %d; want 403", resp.StatusCode)
	}
}

func TestAuthorize_Route_RequiredScopesSatisfied(t *testing.T) {
	app := fiber.New()
	app.Use(withClaims(&auth.Claims{Scopes: []string{"orders:read"}}))
	app.Use(withRouteConfig(&models.RouteConfig{
		Route: models.Route{RequiredScopes: []string{"orders:read"}},
	}))
	app.Use(Authorize())
	app.Get("/orders", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	req := httptest.NewRequest("GET", "/orders", nil)
	resp, _ := app.Test(req)
	if resp.StatusCode != 200 {
		t.Errorf("status = %d; want 200", resp.StatusCode)
	}
}

func TestAuthorize_Route_MissingScope_Returns403(t *testing.T) {
	app := fiber.New()
	app.Use(withClaims(&auth.Claims{Scopes: []string{"orders:read"}}))
	app.Use(withRouteConfig(&models.RouteConfig{
		Route: models.Route{RequiredScopes: []string{"orders:write"}},
	}))
	app.Use(Authorize())
	app.Get("/orders", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	req := httptest.NewRequest("GET", "/orders", nil)
	resp, _ := app.Test(req)
	if resp.StatusCode != 403 {
		t.Errorf("status = %d; want 403", resp.StatusCode)
	}
}

func TestAuthorize_Route_WildcardScopeGrants(t *testing.T) {
	app := fiber.New()
	app.Use(withClaims(&auth.Claims{Scopes: []string{"orders:*"}}))
	app.Use(withRouteConfig(&models.RouteConfig{
		Route: models.Route{RequiredScopes: []string{"orders:delete"}},
	}))
	app.Use(Authorize())
	app.Delete("/orders/1", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	req := httptest.NewRequest("DELETE", "/orders/1", nil)
	resp, _ := app.Test(req)
	if resp.StatusCode != 200 {
		t.Errorf("status = %d; want 200", resp.StatusCode)
	}
}

func TestAuthorize_Route_NoRequiredScopes_PassesThrough(t *testing.T) {
	app := fiber.New()
	app.Use(withClaims(&auth.Claims{Scopes: []string{}}))
	app.Use(withRouteConfig(&models.RouteConfig{
		Route: models.Route{RequiredScopes: nil},
	}))
	app.Use(Authorize())
	app.Get("/public", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	req := httptest.NewRequest("GET", "/public", nil)
	resp, _ := app.Test(req)
	if resp.StatusCode != 200 {
		t.Errorf("status = %d; want 200", resp.StatusCode)
	}
}

func TestAuthorize_Admin_SpecificAdminScope(t *testing.T) {
	app := fiber.New()
	app.Use(withClaims(&auth.Claims{Scopes: []string{"admin:read"}}))
	app.Use(Authorize())
	app.Get("/admin/services", func(c *fiber.Ctx) error { return c.SendStatus(200) })

	req := httptest.NewRequest("GET", "/admin/services", nil)
	resp, _ := app.Test(req)
	if resp.StatusCode != 200 {
		t.Errorf("admin:read scope should satisfy admin check; status = %d", resp.StatusCode)
	}
}
