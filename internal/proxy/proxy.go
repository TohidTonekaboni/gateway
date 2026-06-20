package proxy

import (
	"errors"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/valyala/fasthttp"
)

// maxProxyRetries is the number of retries on transport errors (connection refused,
// connection reset). Timeouts are never retried — a slow upstream stays slow.
const maxProxyRetries = 2

type Proxy struct {
	client *fasthttp.Client
}

func New() *Proxy {
	return &Proxy{
		client: &fasthttp.Client{
			MaxConnsPerHost:          512,
			ReadTimeout:              60 * time.Second,
			WriteTimeout:             60 * time.Second,
			MaxIdleConnDuration:      90 * time.Second,
			NoDefaultUserAgentHeader: true,
		},
	}
}

// Forward proxies the Fiber request to targetURL. On transport errors (not
// timeouts, not HTTP 4xx/5xx) it retries up to maxProxyRetries times.
func (p *Proxy) Forward(c *fiber.Ctx, targetURL string) error {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.Header.SetMethodBytes(c.Request().Header.Method())
	req.SetRequestURI(targetURL)
	req.SetBody(c.Body())

	// Copy client headers; strip auth and hop-by-hop headers.
	c.Request().Header.VisitAll(func(k, v []byte) {
		switch string(k) {
		case "Authorization", "X-API-Key", "Content-Length":
			// Stripped: upstream uses its own credentials; Content-Length
			// is recomputed by fasthttp from the body.
		default:
			req.Header.SetBytesKV(k, v)
		}
	})
	RemoveHopByHopRequestHeaders(req)

	// Propagate gateway-injected tracing headers.
	for _, h := range []string{"X-Request-ID", "X-Tenant-ID", "X-User-ID"} {
		if val := c.Get(h); val != "" {
			req.Header.Set(h, val)
		}
	}

	timeout, _ := c.Locals("request_timeout").(time.Duration)
	if timeout <= 0 {
		timeout = 30 * time.Second
	}

	var lastErr error
	for attempt := 0; attempt <= maxProxyRetries; attempt++ {
		if attempt > 0 {
			resp.Reset()
		}
		err := p.client.DoTimeout(req, resp, timeout)
		if err == nil {
			lastErr = nil
			break
		}
		// Timeout: no point retrying — the upstream is already slow.
		if errors.Is(err, fasthttp.ErrTimeout) {
			return fiber.NewError(fiber.StatusGatewayTimeout, "upstream timeout")
		}
		lastErr = err
	}
	if lastErr != nil {
		return fiber.NewError(fiber.StatusBadGateway, "upstream unreachable")
	}

	RemoveHopByHopResponseHeaders(resp)
	resp.Header.VisitAll(func(k, v []byte) {
		c.Response().Header.SetBytesKV(k, v)
	})
	c.Status(resp.StatusCode())
	c.Response().SetBody(resp.Body())
	return nil
}
