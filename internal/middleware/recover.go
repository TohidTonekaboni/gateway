package middleware

import (
	"runtime/debug"

	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

func Recover(log *zap.Logger) fiber.Handler {
	return func(c *fiber.Ctx) error {
		defer func() {
			if r := recover(); r != nil {
				log.Error("panic recovered",
					zap.Any("panic", r),
					zap.ByteString("stack", debug.Stack()),
					zap.String("request_id", c.GetRespHeader("X-Request-ID")),
					zap.String("path", c.Path()),
				)
				_ = c.SendStatus(fiber.StatusInternalServerError)
			}
		}()
		return c.Next()
	}
}
