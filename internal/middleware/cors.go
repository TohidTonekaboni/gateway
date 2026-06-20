package middleware

import (
	"strings"

	"github.com/gofiber/fiber/v2"
)

// CORS sets Access-Control-* headers based on the provided allowed origins.
// Pass []string{"*"} to allow all origins.
func CORS(allowedOrigins []string) fiber.Handler {
	wildcard := len(allowedOrigins) == 0 || allowedOrigins[0] == "*"

	originSet := make(map[string]struct{}, len(allowedOrigins))
	for _, o := range allowedOrigins {
		originSet[strings.ToLower(strings.TrimSpace(o))] = struct{}{}
	}

	return func(c *fiber.Ctx) error {
		origin := c.Get("Origin")
		if origin == "" {
			return c.Next()
		}

		allowed := wildcard
		if !allowed {
			_, allowed = originSet[strings.ToLower(origin)]
		}

		if allowed {
			c.Set("Access-Control-Allow-Origin", origin)
			c.Set("Access-Control-Allow-Methods", "GET,POST,PUT,DELETE,PATCH,OPTIONS")
			c.Set("Access-Control-Allow-Headers", "Content-Type,Authorization,X-Request-ID,X-API-Key")
			c.Set("Vary", "Origin")
		}

		if c.Method() == fiber.MethodOptions {
			return c.SendStatus(fiber.StatusNoContent)
		}
		return c.Next()
	}
}
