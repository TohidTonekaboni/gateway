package middleware

import (
	"errors"
	"os"
	"strings"
	"time"

	"github.com/gofiber/fiber/v2"

	"gateway/internal/auth"
	"gateway/internal/events"
	"gateway/internal/metrics"
	"gateway/internal/models"
	"gateway/internal/registry"
)

// Auth enforces authentication on routes where auth_required=true and all /admin paths.
// On success it populates c.Locals("claims") and c.Locals("route_config").
// On failure it increments gateway_auth_failures_total, publishes an AuthEvent, returns 401.
func Auth(jwtv *auth.JWTVerifier, apiKeys *auth.APIKeyService, reg *registry.Registry, m *metrics.Metrics, p *events.Producer) fiber.Handler {
	return func(c *fiber.Ctx) error {
		path := c.Path()

		if path == "/healthz" || path == "/readyz" {
			return c.Next()
		}

		if strings.HasPrefix(path, "/admin") {
			// Static admin token bypass — set ADMIN_TOKEN in .env for local dev.
			if tok := os.Getenv("ADMIN_TOKEN"); tok != "" {
				if c.Get("Authorization") == "Bearer "+tok {
					return c.Next()
				}
			}
			claims, err := verifyCredentials(c, jwtv, apiKeys)
			if err != nil {
				recordAuthFailure(m, err, c.Method())
				publishAuthEvent(p, c, err)
				return fiber.NewError(fiber.StatusUnauthorized, authErrMsg(err))
			}
			c.Locals("claims", claims)
			return c.Next()
		}

		var routeCfg *models.RouteConfig
		if v := c.Locals("route_config"); v != nil {
			routeCfg = v.(*models.RouteConfig)
		} else {
			cfg, err := reg.GetRoute(c.Context(), c.Method(), path)
			if errors.Is(err, registry.ErrNotFound) {
				return c.Next()
			}
			if err == nil {
				routeCfg = cfg
				c.Locals("route_config", routeCfg)
			}
		}

		if routeCfg != nil && !routeCfg.AuthRequired {
			return c.Next()
		}

		claims, authErr := verifyCredentials(c, jwtv, apiKeys)
		if authErr != nil {
			recordAuthFailure(m, authErr, c.Method())
			publishAuthEvent(p, c, authErr)
			return fiber.NewError(fiber.StatusUnauthorized, authErrMsg(authErr))
		}
		c.Locals("claims", claims)
		return c.Next()
	}
}

func verifyCredentials(c *fiber.Ctx, jwtv *auth.JWTVerifier, apiKeys *auth.APIKeyService) (*auth.Claims, error) {
	if bearer := c.Get("Authorization"); bearer != "" {
		token, ok := strings.CutPrefix(bearer, "Bearer ")
		if !ok || token == "" {
			return nil, errors.New("malformed Authorization header")
		}
		return jwtv.Verify(c.Context(), token)
	}
	if key := c.Get("X-API-Key"); key != "" {
		return apiKeys.Lookup(c.Context(), key)
	}
	return nil, errors.New("missing credentials")
}

func authErrMsg(err error) string {
	switch {
	case errors.Is(err, auth.ErrAPIKeyNotFound):
		return "invalid api key"
	case errors.Is(err, auth.ErrAPIKeyRevoked):
		return "api key revoked"
	case errors.Is(err, auth.ErrAPIKeyExpired):
		return "api key expired"
	default:
		return "unauthorized"
	}
}

func authFailureReason(err error) string {
	switch {
	case errors.Is(err, auth.ErrAPIKeyNotFound):
		return "invalid_key"
	case errors.Is(err, auth.ErrAPIKeyRevoked):
		return "revoked"
	case errors.Is(err, auth.ErrAPIKeyExpired):
		return "expired"
	default:
		return "unauthorized"
	}
}

func recordAuthFailure(m *metrics.Metrics, err error, method string) {
	if m == nil {
		return
	}
	m.AuthFailures.WithLabelValues(authFailureReason(err), method).Inc()
}

func publishAuthEvent(p *events.Producer, c *fiber.Ctx, err error) {
	requestID, _ := c.Locals("request_id").(string)
	tenantID := ""
	if cl, ok := c.Locals("claims").(*auth.Claims); ok {
		tenantID = cl.TenantID
	}
	p.Publish(events.TopicAuth, events.AuthEvent{
		RequestID: requestID,
		TenantID:  tenantID,
		Method:    c.Method(),
		Path:      c.Path(),
		Reason:    authFailureReason(err),
		Timestamp: time.Now(),
	})
}
