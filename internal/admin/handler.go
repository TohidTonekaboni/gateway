package admin

import (
	"errors"
	"time"

	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"

	"gateway/internal/auth"
	"gateway/internal/events"
	"gateway/internal/registry"
)

type Handler struct {
	reg *registry.Registry
	log *zap.Logger
	p   *events.Producer
}

func NewHandler(reg *registry.Registry, log *zap.Logger, p *events.Producer) *Handler {
	return &Handler{reg: reg, log: log, p: p}
}

// ── Services ─────────────────────────────────────────────────────────────────

func (h *Handler) CreateService(c *fiber.Ctx) error {
	var req registry.CreateServiceRequest
	if err := c.BodyParser(&req); err != nil {
		return fiber.NewError(fiber.StatusBadRequest, "invalid request body")
	}
	if req.Name == "" {
		return fiber.NewError(fiber.StatusBadRequest, "name is required")
	}

	svc, err := h.reg.CreateService(c.Context(), req)
	if err != nil {
		h.log.Error("admin: create service failed", zap.Error(err), zap.String("name", req.Name))
		return fiber.NewError(fiber.StatusInternalServerError, "failed to create service")
	}

	h.log.Info("admin: service created", zap.String("id", svc.ID), zap.String("name", svc.Name))
	h.publishAdminEvent(c, "service_created", svc.ID)
	return c.Status(fiber.StatusCreated).JSON(svc)
}

func (h *Handler) ListServices(c *fiber.Ctx) error {
	services, err := h.reg.ListServices(c.Context())
	if err != nil {
		h.log.Error("admin: list services failed", zap.Error(err))
		return fiber.NewError(fiber.StatusInternalServerError, "failed to list services")
	}
	if services == nil {
		return c.JSON(fiber.Map{"services": []struct{}{}, "count": 0})
	}
	return c.JSON(fiber.Map{"services": services, "count": len(services)})
}

func (h *Handler) GetService(c *fiber.Ctx) error {
	id := c.Params("id")
	svc, err := h.reg.GetService(c.Context(), id)
	if err != nil {
		if errors.Is(err, registry.ErrNotFound) {
			return fiber.NewError(fiber.StatusNotFound, "service not found")
		}
		h.log.Error("admin: get service failed", zap.Error(err), zap.String("id", id))
		return fiber.NewError(fiber.StatusInternalServerError, "failed to get service")
	}
	return c.JSON(svc)
}

func (h *Handler) DeleteService(c *fiber.Ctx) error {
	id := c.Params("id")
	if err := h.reg.DeleteService(c.Context(), id); err != nil {
		if errors.Is(err, registry.ErrNotFound) {
			return fiber.NewError(fiber.StatusNotFound, "service not found")
		}
		h.log.Error("admin: delete service failed", zap.Error(err), zap.String("id", id))
		return fiber.NewError(fiber.StatusInternalServerError, "failed to delete service")
	}

	h.log.Info("admin: service deleted", zap.String("id", id))
	h.publishAdminEvent(c, "service_deleted", id)
	return c.SendStatus(fiber.StatusNoContent)
}

// ── Tenants ───────────────────────────────────────────────────────────────────

func (h *Handler) CreateTenant(c *fiber.Ctx) error {
	var req registry.CreateTenantRequest
	if err := c.BodyParser(&req); err != nil {
		return fiber.NewError(fiber.StatusBadRequest, "invalid request body")
	}
	if req.Name == "" {
		return fiber.NewError(fiber.StatusBadRequest, "name is required")
	}

	tenant, err := h.reg.CreateTenant(c.Context(), req)
	if err != nil {
		h.log.Error("admin: create tenant failed", zap.Error(err), zap.String("name", req.Name))
		return fiber.NewError(fiber.StatusInternalServerError, "failed to create tenant")
	}

	h.log.Info("admin: tenant created", zap.String("id", tenant.ID), zap.String("name", tenant.Name))
	h.publishAdminEvent(c, "tenant_created", tenant.ID)
	return c.Status(fiber.StatusCreated).JSON(tenant)
}

// ── API Keys ──────────────────────────────────────────────────────────────────

func (h *Handler) CreateAPIKey(c *fiber.Ctx) error {
	tenantID := c.Params("id")
	var req registry.CreateAPIKeyRequest
	if err := c.BodyParser(&req); err != nil {
		return fiber.NewError(fiber.StatusBadRequest, "invalid request body")
	}

	key, rawKey, err := h.reg.CreateAPIKey(c.Context(), tenantID, req)
	if err != nil {
		h.log.Error("admin: create api key failed", zap.Error(err), zap.String("tenant_id", tenantID))
		return fiber.NewError(fiber.StatusInternalServerError, "failed to create api key")
	}

	h.log.Info("admin: api key created", zap.String("id", key.ID), zap.String("tenant_id", tenantID))
	h.publishAdminEvent(c, "api_key_created", key.ID)
	return c.Status(fiber.StatusCreated).JSON(fiber.Map{
		"id":         key.ID,
		"tenant_id":  key.TenantID,
		"scopes":     key.Scopes,
		"expires_at": key.ExpiresAt,
		"created_at": key.CreatedAt,
		"raw_key":    rawKey,
	})
}

func (h *Handler) RevokeAPIKey(c *fiber.Ctx) error {
	id := c.Params("id")
	if err := h.reg.RevokeAPIKey(c.Context(), id); err != nil {
		if errors.Is(err, registry.ErrNotFound) {
			return fiber.NewError(fiber.StatusNotFound, "api key not found")
		}
		h.log.Error("admin: revoke api key failed", zap.Error(err), zap.String("id", id))
		return fiber.NewError(fiber.StatusInternalServerError, "failed to revoke api key")
	}

	h.log.Info("admin: api key revoked", zap.String("id", id))
	h.publishAdminEvent(c, "api_key_revoked", id)
	return c.SendStatus(fiber.StatusNoContent)
}

func (h *Handler) publishAdminEvent(c *fiber.Ctx, action, resourceID string) {
	if h.p == nil {
		return
	}
	requestID, _ := c.Locals("request_id").(string)
	actor := ""
	if cl, ok := c.Locals("claims").(*auth.Claims); ok {
		actor = cl.Subject
	}
	h.p.Publish(events.TopicAdmin, events.AdminEvent{
		RequestID:  requestID,
		Actor:      actor,
		Action:     action,
		ResourceID: resourceID,
		Timestamp:  time.Now(),
	})
}
