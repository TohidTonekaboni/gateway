package middleware

import (
	"net"
	"strings"

	"github.com/gofiber/fiber/v2"

	"gateway/internal/models"
)

// IPAllowList enforces per-route CIDR allowlists. It reads the resolved route
// from c.Locals("route_config") (populated by AIBudget middleware before this
// one in the chain). Routes with an empty allowlist pass through unrestricted.
func IPAllowList() fiber.Handler {
	return func(c *fiber.Ctx) error {
		routeCfg, _ := c.Locals("route_config").(*models.RouteConfig)
		if routeCfg == nil || len(routeCfg.AllowedCIDRs) == 0 {
			return c.Next()
		}

		src := realClientIP(c)
		ip := net.ParseIP(src)
		if ip == nil {
			return fiber.NewError(fiber.StatusForbidden, "invalid source IP")
		}

		for _, cidr := range routeCfg.AllowedCIDRs {
			_, network, err := net.ParseCIDR(cidr)
			if err != nil {
				continue
			}
			if network.Contains(ip) {
				return c.Next()
			}
		}
		return fiber.NewError(fiber.StatusForbidden, "source IP not in allowlist")
	}
}

// SecureHeaders injects standard security response headers on every response.
func SecureHeaders() fiber.Handler {
	return func(c *fiber.Ctx) error {
		err := c.Next()
		c.Set("X-Content-Type-Options", "nosniff")
		c.Set("X-Frame-Options", "DENY")
		c.Set("X-XSS-Protection", "1; mode=block")
		c.Set("Referrer-Policy", "strict-origin-when-cross-origin")
		return err
	}
}

// realClientIP extracts the originating client IP from proxy headers.
func realClientIP(c *fiber.Ctx) string {
	if ip := c.Get("X-Real-IP"); ip != "" {
		return strings.TrimSpace(ip)
	}
	if fwd := c.Get("X-Forwarded-For"); fwd != "" {
		return strings.TrimSpace(strings.SplitN(fwd, ",", 2)[0])
	}
	return c.IP()
}
