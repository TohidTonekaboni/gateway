package middleware

import (
	"time"

	"github.com/gofiber/fiber/v2"
)

// Timeout stores the per-request deadline in locals.
// Enforcement happens in the proxy via fasthttp.Client.DoTimeout.
func Timeout(d time.Duration) fiber.Handler {
	if d <= 0 {
		d = 30 * time.Second
	}
	return func(c *fiber.Ctx) error {
		c.Locals("request_timeout", d)
		return c.Next()
	}
}
