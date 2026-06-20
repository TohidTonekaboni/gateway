package middleware

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/redis/go-redis/v9"

	"gateway/internal/metrics"
	"gateway/internal/models"
	"gateway/internal/registry"
	"gateway/pkg/xhash"
)

func RateLimit(rdb *redis.Client, reg *registry.Registry, m *metrics.Metrics) fiber.Handler {
	return func(c *fiber.Ctx) error {
		path := c.Path()
		if path == "/healthz" || path == "/readyz" || strings.HasPrefix(path, "/admin") {
			return c.Next()
		}

		var routeCfg *models.RouteConfig
		if v := c.Locals("route_config"); v != nil {
			routeCfg = v.(*models.RouteConfig)
		} else {
			cfg, err := reg.GetRoute(c.Context(), c.Method(), path)
			if err != nil {
				return c.Next()
			}
			routeCfg = cfg
			c.Locals("route_config", routeCfg)
		}

		limit := routeCfg.RateLimitRPM
		if limit <= 0 {
			return c.Next()
		}

		tenantKey := extractTenantHint(c)
		window := time.Now().Unix()
		key := fmt.Sprintf("rl:%s:%s:%d", tenantKey, routeCfg.Route.ID, window)

		count, err := rlIncr(c.Context(), rdb, key)
		if err != nil {
			return c.Next()
		}

		c.Set("X-RateLimit-Limit", fmt.Sprintf("%d", limit))

		if int(count) > limit {
			if m != nil {
				m.RateLimitRejected.WithLabelValues(tenantKey, routeCfg.Route.ID).Inc()
			}
			c.Locals("rate_limited", true) // read by Logger middleware (position 11)
			c.Set("Retry-After", "1")
			c.Set("X-RateLimit-Remaining", "0")
			return c.Status(fiber.StatusTooManyRequests).JSON(fiber.Map{
				"error":       "rate limit exceeded",
				"limit":       limit,
				"retry_after": 1,
			})
		}

		c.Set("X-RateLimit-Remaining", fmt.Sprintf("%d", limit-int(count)))
		return c.Next()
	}
}

func rlIncr(ctx context.Context, rdb *redis.Client, key string) (int64, error) {
	pipe := rdb.Pipeline()
	incr := pipe.Incr(ctx, key)
	pipe.Expire(ctx, key, 2*time.Second)
	if _, err := pipe.Exec(ctx); err != nil {
		return 0, err
	}
	return incr.Val(), nil
}

func extractTenantHint(c *fiber.Ctx) string {
	if bearer := c.Get("Authorization"); strings.HasPrefix(bearer, "Bearer ") {
		parts := strings.SplitN(strings.TrimPrefix(bearer, "Bearer "), ".", 3)
		if len(parts) == 3 {
			if payload, err := base64.RawURLEncoding.DecodeString(parts[1]); err == nil {
				var claims struct {
					TenantID string `json:"tenant_id"`
				}
				if json.Unmarshal(payload, &claims) == nil && claims.TenantID != "" {
					return claims.TenantID
				}
			}
		}
	}
	if key := c.Get("X-API-Key"); key != "" {
		return xhash.Hash(key)[:16]
	}
	return c.IP()
}
