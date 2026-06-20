package middleware

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"gateway/internal/auth"
	"gateway/internal/events"
	"gateway/internal/metrics"
	"gateway/internal/models"
	"gateway/internal/proxy"
	"gateway/internal/registry"
)

// AIBudget enforces per-tenant token budgets, rewrites model aliases, injects
// upstream credentials, and tracks token usage for routes tagged type=ai.
// It must be registered AFTER Logger so that Logger's post-execution (after c.Next())
// can read the ai_* locals this middleware sets.
func AIBudget(
	rdb *redis.Client,
	reg *registry.Registry,
	m *metrics.Metrics,
	p *events.Producer,
	log *zap.Logger,
) fiber.Handler {
	return func(c *fiber.Ctx) error {
		// Resolve route config — reuse from locals if an earlier middleware set it,
		// otherwise fetch from registry (Redis cache hit in < 1 ms).
		var routeCfg *models.RouteConfig
		if v, ok := c.Locals("route_config").(*models.RouteConfig); ok && v != nil {
			routeCfg = v
		} else {
			var err error
			routeCfg, err = reg.GetRoute(c.Context(), c.Method(), c.Path())
			if err != nil {
				if errors.Is(err, registry.ErrNotFound) {
					return c.Next() // not a registered route; let dynamicProxy handle 404
				}
				log.Warn("ai budget: route lookup failed", zap.Error(err))
				return c.Next()
			}
			// Cache for dynamicProxy to avoid a second lookup.
			c.Locals("route_config", routeCfg)
		}

		// Only activate for AI services with a non-zero token budget.
		if routeCfg.ServiceType != models.ServiceTypeAI {
			return c.Next()
		}

		// ── Pre-request: budget check + model rewrite + credential injection ───────

		body := c.Body()
		requestedModel := proxy.ExtractModelField(body)

		// Rewrite model alias and get the real model name.
		newBody, realModel := proxy.RewriteModel(body, routeCfg.ModelAlias)
		if realModel == "" {
			realModel = requestedModel // fallback when body is not JSON
		}
		if len(newBody) != len(body) {
			c.Request().SetBody(newBody)
		}

		// Inject service-level upstream API key (replaces client credential).
		if routeCfg.UpstreamAPIKey != "" {
			c.Request().Header.Set("Authorization", "Bearer "+routeCfg.UpstreamAPIKey)
		}

		// Determine tenant from verified claims.
		tenantID := ""
		if cl, ok := c.Locals("claims").(*auth.Claims); ok && cl != nil {
			tenantID = cl.TenantID
		}

		// Token budget check (only when budget is configured).
		if routeCfg.TokenBudgetRPM > 0 {
			window := time.Now().Unix() / 60
			budgetKey := fmt.Sprintf("ai_budget:%s:%s:%d", tenantID, realModel, window)

			currentStr, _ := rdb.Get(c.Context(), budgetKey).Result()
			current, _ := strconv.ParseInt(currentStr, 10, 64)
			estimated := int64(len(body) / 4) // tiktoken-like heuristic: chars ÷ 4

			if current+estimated > int64(routeCfg.TokenBudgetRPM) {
				c.Set("X-Token-Budget-Exceeded", "true")
				c.Set("X-Token-Budget-Limit", strconv.Itoa(routeCfg.TokenBudgetRPM))
				return c.Status(fiber.StatusTooManyRequests).JSON(fiber.Map{
					"error":      "token budget exceeded",
					"budget_rpm": routeCfg.TokenBudgetRPM,
					"current":    current,
					"model":      realModel,
				})
			}
		}

		// Propagate AI context so Logger can publish the usage event.
		c.Locals("ai_model", realModel)
		c.Locals("ai_tenant_id", tenantID)
		c.Locals("ai_cost_per_1k", routeCfg.CostPer1kTokens)

		// ── Proxy request ─────────────────────────────────────────────────────────

		err := c.Next()

		// ── Post-response: extract actual usage + update Redis + update metrics ───

		promptTokens, completionTokens := proxy.ExtractUsage(c.Response().Body())
		totalTokens := promptTokens + completionTokens

		if totalTokens > 0 && routeCfg.TokenBudgetRPM > 0 {
			window := time.Now().Unix() / 60
			budgetKey := fmt.Sprintf("ai_budget:%s:%s:%d", tenantID, realModel, window)
			// Update with actual consumption; TTL 62 s covers minute boundary.
			rdb.IncrBy(c.Context(), budgetKey, totalTokens)
			rdb.Expire(c.Context(), budgetKey, 62*time.Second)
		}

		if m != nil && totalTokens > 0 {
			m.AITokens.WithLabelValues(realModel, tenantID, "input").Add(float64(promptTokens))
			m.AITokens.WithLabelValues(realModel, tenantID, "output").Add(float64(completionTokens))
		}

		// Write actuals back to locals so Logger can publish the Kafka event.
		c.Locals("ai_prompt_tokens", promptTokens)
		c.Locals("ai_completion_tokens", completionTokens)

		return err
	}
}
