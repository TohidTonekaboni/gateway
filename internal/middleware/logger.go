package middleware

import (
	"time"

	"github.com/gofiber/fiber/v2"

	"gateway/internal/auth"
	"gateway/internal/events"
)

// Logger is position 11 (last) in the middleware pipeline. It wraps the entire
// request chain via c.Next() and, after the response is built, publishes an
// AccessEvent to gateway.access and an ErrorEvent to gateway.errors for 5xx
// responses — both fire asynchronously (non-blocking channel send).
func Logger(p *events.Producer) fiber.Handler {
	return func(c *fiber.Ctx) error {
		start := time.Now()
		err := c.Next()
		latency := time.Since(start)

		requestID, _ := c.Locals("request_id").(string)
		upstream, _ := c.Locals("upstream_url").(string)
		rateLimited, _ := c.Locals("rate_limited").(bool)

		tenantID := ""
		authMethod := ""
		if cl, ok := c.Locals("claims").(*auth.Claims); ok {
			tenantID = cl.TenantID
			authMethod = cl.AuthMethod
		}

		now := time.Now()
		statusCode := c.Response().StatusCode()
		clientIP := c.IP()
		userAgent := c.Get("User-Agent")

		p.Publish(events.TopicAccess, events.AccessEvent{
			RequestID:   requestID,
			TenantID:    tenantID,
			Method:      c.Method(),
			Path:        c.Path(),
			Upstream:    upstream,
			StatusCode:  statusCode,
			LatencyMs:   latency.Milliseconds(),
			RateLimited: rateLimited,
			AuthMethod:  authMethod,
			UserAgent:   userAgent,
			ClientIP:    clientIP,
			Timestamp:   now,
		})

		if statusCode >= 500 {
			p.Publish(events.TopicErrors, events.ErrorEvent{
				RequestID:  requestID,
				TenantID:   tenantID,
				Method:     c.Method(),
				Path:       c.Path(),
				Upstream:   upstream,
				StatusCode: statusCode,
				ClientIP:   clientIP,
				Timestamp:  now,
			})
		}

		return err
	}
}
