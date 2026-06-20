package admin

import "github.com/gofiber/fiber/v2"

func RegisterRoutes(app *fiber.App, h *Handler) {
	g := app.Group("/admin")

	g.Post("/services", h.CreateService)
	g.Get("/services", h.ListServices)
	g.Get("/services/:id", h.GetService)
	g.Delete("/services/:id", h.DeleteService)

	g.Post("/tenants", h.CreateTenant)
	g.Post("/tenants/:id/api-keys", h.CreateAPIKey)
	g.Delete("/api-keys/:id", h.RevokeAPIKey)
}
