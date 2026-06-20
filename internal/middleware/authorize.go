package middleware

import (
	"strings"

	"github.com/gofiber/fiber/v2"

	"gateway/internal/auth"
	"gateway/internal/models"
)

// Authorize checks route-level required_scopes against verified claims.
// Must be wired after Auth so c.Locals("claims") is already set.
func Authorize() fiber.Handler {
	return func(c *fiber.Ctx) error {
		claims, _ := c.Locals("claims").(*auth.Claims)
		if claims == nil {
			// Auth was skipped (auth_required=false); nothing to check.
			return c.Next()
		}

		// Admin routes require any "admin:…" scope.
		if strings.HasPrefix(c.Path(), "/admin") {
			if !hasAdminScope(claims.Scopes) {
				return fiber.NewError(fiber.StatusForbidden, "admin scope required")
			}
			return c.Next()
		}

		// Proxy routes: check required_scopes from the resolved route config.
		routeCfg, _ := c.Locals("route_config").(*models.RouteConfig)
		if routeCfg == nil || len(routeCfg.RequiredScopes) == 0 {
			return c.Next()
		}

		for _, need := range routeCfg.RequiredScopes {
			if !hasScope(claims.Scopes, need) {
				return fiber.NewError(fiber.StatusForbidden, "insufficient scope: "+need)
			}
		}
		return c.Next()
	}
}

// hasScope checks whether granted satisfies required.
// "orders:*" granted satisfies "orders:read" required.
func hasScope(granted []string, required string) bool {
	for _, g := range granted {
		if g == required {
			return true
		}
		if strings.HasSuffix(g, ":*") && strings.HasPrefix(required, g[:len(g)-1]) {
			return true
		}
	}
	return false
}

func hasAdminScope(scopes []string) bool {
	for _, s := range scopes {
		if s == "admin:*" || strings.HasPrefix(s, "admin:") {
			return true
		}
	}
	return false
}
