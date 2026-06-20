package middleware

import (
	"net/http/httptest"
	"testing"

	"github.com/gofiber/fiber/v2"
)

func newLoggerApp(statusCode int) *fiber.App {
	app := fiber.New()
	app.Use(Logger(nil)) // nil producer = no-op
	app.Get("/*", func(c *fiber.Ctx) error {
		return c.SendStatus(statusCode)
	})
	return app
}

func TestLogger_PassesThroughResponse(t *testing.T) {
	app := newLoggerApp(200)
	resp, err := app.Test(httptest.NewRequest("GET", "/test", nil))
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 200 {
		t.Errorf("want 200 got %d", resp.StatusCode)
	}
}

func TestLogger_NilProducer_DoesNotPanic(t *testing.T) {
	app := newLoggerApp(200)
	if _, err := app.Test(httptest.NewRequest("GET", "/", nil)); err != nil {
		t.Fatalf("nil producer caused error: %v", err)
	}
}

func TestLogger_PassesThroughHandlerError(t *testing.T) {
	app := fiber.New(fiber.Config{
		ErrorHandler: func(c *fiber.Ctx, err error) error {
			return c.Status(500).SendString(err.Error())
		},
	})
	app.Use(Logger(nil))
	app.Get("/", func(c *fiber.Ctx) error {
		return fiber.NewError(500, "upstream error")
	})

	resp, err := app.Test(httptest.NewRequest("GET", "/", nil))
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 500 {
		t.Errorf("want 500 got %d", resp.StatusCode)
	}
}

func TestLogger_StatusCodeCapturedAfterNext(t *testing.T) {
	var capturedStatus int
	app := fiber.New()
	app.Use(func(c *fiber.Ctx) error {
		err := c.Next()
		capturedStatus = c.Response().StatusCode()
		return err
	})
	app.Use(Logger(nil))
	app.Get("/", func(c *fiber.Ctx) error { return c.SendStatus(201) })

	app.Test(httptest.NewRequest("GET", "/", nil)) //nolint:errcheck
	if capturedStatus != 201 {
		t.Errorf("want 201 got %d", capturedStatus)
	}
}

func TestLogger_RateLimitedLocalIsRead(t *testing.T) {
	app := fiber.New()
	app.Use(func(c *fiber.Ctx) error {
		c.Locals("rate_limited", true) // simulate rate limiter
		return c.Next()
	})
	app.Use(Logger(nil))
	app.Get("/", func(c *fiber.Ctx) error { return c.SendStatus(429) })

	resp, err := app.Test(httptest.NewRequest("GET", "/", nil))
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 429 {
		t.Errorf("want 429 got %d", resp.StatusCode)
	}
}

func TestLogger_5xx_DoesNotPanicWithNilProducer(t *testing.T) {
	app := newLoggerApp(503)
	resp, err := app.Test(httptest.NewRequest("GET", "/error", nil))
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 503 {
		t.Errorf("want 503 got %d", resp.StatusCode)
	}
}
