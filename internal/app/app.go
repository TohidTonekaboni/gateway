package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"github.com/sony/gobreaker"
	"go.uber.org/zap"

	"gateway/internal/admin"
	"gateway/internal/auth"
	"gateway/internal/cache"
	"gateway/internal/circuitbreaker"
	"gateway/internal/events"
	"gateway/internal/loadbalancer"
	"gateway/internal/logging"
	"gateway/internal/metrics"
	"gateway/internal/middleware"
	"gateway/internal/models"
	"gateway/internal/proxy"
	"gateway/internal/registry"
)

type App struct {
	Fiber           *fiber.App
	DB              *pgxpool.Pool
	Redis           *redis.Client
	Cache           *cache.Cache
	Config          Config
	Log             *zap.Logger
	Proxy           *proxy.Proxy
	Registry        *registry.Registry
	JWTVerifier     *auth.JWTVerifier
	APIKeyService   *auth.APIKeyService
	LBManager       *loadbalancer.Manager
	CBManager       *circuitbreaker.Manager
	Metrics         *metrics.Metrics
	Producer        *events.Producer
	Shipper         *logging.Shipper
	metricsServer   *http.Server
	healthCtxCancel context.CancelFunc
}

func New(cfg Config) (*App, error) {
	ctx := context.Background()

	log, err := buildLogger(cfg.LogLevel)
	if err != nil {
		return nil, fmt.Errorf("logger: %w", err)
	}

	db, err := pgxpool.New(ctx, cfg.PostgresDSN)
	if err != nil {
		return nil, fmt.Errorf("postgres connect: %w", err)
	}
	if err := db.Ping(ctx); err != nil {
		return nil, fmt.Errorf("postgres ping: %w", err)
	}
	if err := runMigrations(ctx, db); err != nil {
		return nil, fmt.Errorf("migrations: %w", err)
	}

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})

	m := metrics.Get()
	c := cache.NewFromClient(rdb).WithMetrics(m)

	jwksClient := auth.NewJWKSClient(cfg.JWTJwksURL, cfg.JWTIssuer, c)
	if err := jwksClient.Start(ctx); err != nil {
		log.Warn("JWKS startup failed; JWT auth disabled", zap.Error(err))
	}
	jwtVerifier := auth.NewJWTVerifier(jwksClient, cfg.JWTIssuer, cfg.JWTAudience, c)
	apiKeyService := auth.NewAPIKeyService(db, c)

	bodyLimit := cfg.MaxBodyBytes
	if bodyLimit <= 0 {
		bodyLimit = 4 * 1024 * 1024 // 4 MB default
	}
	fiberApp := fiber.New(fiber.Config{
		AppName:               cfg.AppName,
		DisableStartupMessage: cfg.Env == "production",
		BodyLimit:             bodyLimit,
	})

	reg := registry.New(db, c)

	healthCtx, healthCancel := context.WithCancel(context.Background())
	registry.NewHealthChecker(reg, cfg.HealthCheckInterval, log, m).Start(healthCtx)

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	metricsServer := &http.Server{Addr: cfg.MetricsAddr, Handler: mux}
	go func() {
		if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server error", zap.Error(err))
		}
	}()

	producer := events.New(cfg.KafkaBrokers, m, log)

	var shipper *logging.Shipper
	if cfg.ElasticsearchEnabled && len(cfg.KafkaBrokers) > 0 {
		shipper, err = logging.New(logging.Config{
			Brokers:     cfg.KafkaBrokers,
			ESAddresses: cfg.ElasticsearchAddresses,
			ESUsername:  cfg.ElasticsearchUsername,
			ESPassword:  cfg.ElasticsearchPassword,
			Log:         log,
		})
		if err != nil {
			log.Warn("log shipper init failed; ES indexing disabled", zap.Error(err))
		} else {
			shipper.Start(ctx)
		}
	}

	a := &App{
		Fiber:           fiberApp,
		DB:              db,
		Redis:           rdb,
		Cache:           c,
		Config:          cfg,
		Log:             log,
		Proxy:           proxy.New(),
		Registry:        reg,
		JWTVerifier:     jwtVerifier,
		APIKeyService:   apiKeyService,
		LBManager:       loadbalancer.NewManager(),
		CBManager:       circuitbreaker.NewManager(rdb, cfg.CBThreshold, cfg.CBTimeout, m),
		Metrics:         m,
		Producer:        producer,
		Shipper:         shipper,
		metricsServer:   metricsServer,
		healthCtxCancel: healthCancel,
	}

	a.registerRoutes()
	return a, nil
}

func (a *App) registerRoutes() {
	// Security headers on every response, including errors.
	a.Fiber.Use(middleware.SecureHeaders()) // 0

	a.Fiber.Use(middleware.RequestID()) // 1

	// Reject oversized paths before any expensive middleware runs.
	a.Fiber.Use(func(c *fiber.Ctx) error { // 1.5
		if len(c.Path()) > 2048 {
			return fiber.NewError(fiber.StatusRequestURITooLong, "path too long")
		}
		return c.Next()
	})

	a.Fiber.Use(middleware.Recover(a.Log))                                                          // 2
	a.Fiber.Use(middleware.CORS([]string{"*"}))                                                     // 3
	a.Fiber.Use(middleware.Timeout(30 * time.Second))                                               // 4
	a.Fiber.Use(middleware.RateLimit(a.Redis, a.Registry, a.Metrics))                               // 5
	a.Fiber.Use(middleware.Auth(a.JWTVerifier, a.APIKeyService, a.Registry, a.Metrics, a.Producer)) // 6
	a.Fiber.Use(middleware.Authorize())                                                             // 7
	a.Fiber.Use(middleware.MetricsMiddleware(a.Metrics))                                            // 8

	// Logger wraps AIBudget + IPAllowList + dynamicProxy so its post-hook
	// sees ai_* locals after all inner middleware have completed.
	a.Fiber.Use(middleware.Logger(a.Producer))                                          // 11
	a.Fiber.Use(middleware.AIBudget(a.Redis, a.Registry, a.Metrics, a.Producer, a.Log)) // 8.5 — sets route_config in locals
	a.Fiber.Use(middleware.IPAllowList())                                               // 9   — reads route_config set above

	a.Fiber.Get("/healthz", func(c *fiber.Ctx) error {
		return c.SendStatus(fiber.StatusOK)
	})
	a.Fiber.Get("/readyz", func(c *fiber.Ctx) error {
		ctx := c.Context()
		if err := a.DB.Ping(ctx); err != nil {
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
				"ready": false, "error": "postgres unavailable",
			})
		}
		if err := a.Redis.Ping(ctx).Err(); err != nil {
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
				"ready": false, "error": "redis unavailable",
			})
		}
		return c.JSON(fiber.Map{"ready": true})
	})

	admin.RegisterRoutes(a.Fiber, admin.NewHandler(a.Registry, a.Log, a.Producer))
	a.Fiber.All("/*", a.dynamicProxy)
}

func (a *App) dynamicProxy(c *fiber.Ctx) error {
	var routeCfg *models.RouteConfig
	if v := c.Locals("route_config"); v != nil {
		routeCfg = v.(*models.RouteConfig)
	} else {
		var err error
		routeCfg, err = a.Registry.GetRoute(c.Context(), c.Method(), c.Path())
		if err != nil {
			if errors.Is(err, registry.ErrNotFound) {
				return fiber.NewError(fiber.StatusNotFound, "no route found for "+c.Method()+" "+c.Path())
			}
			a.Log.Error("registry lookup failed",
				zap.String("method", c.Method()),
				zap.String("path", c.Path()),
				zap.Error(err),
			)
			return fiber.NewError(fiber.StatusInternalServerError, "route lookup error")
		}
	}

	if len(routeCfg.Upstreams) == 0 {
		return fiber.NewError(fiber.StatusServiceUnavailable, "no healthy upstream for "+routeCfg.ServiceName)
	}

	lb := a.LBManager.Get(routeCfg.Route.ID, loadbalancer.Strategy(routeCfg.LBStrategy))
	upstream := lb.Next(routeCfg.Upstreams, c.IP())
	if upstream == nil {
		return fiber.NewError(fiber.StatusServiceUnavailable, "no upstream available for "+routeCfg.ServiceName)
	}

	if a.CBManager.IsOpen(upstream.ID) {
		return fiber.NewError(fiber.StatusServiceUnavailable,
			fmt.Sprintf("upstream circuit open: %s", upstream.URL))
	}

	c.Locals("upstream_url", upstream.URL)

	a.Metrics.RequestsInFlight.WithLabelValues(upstream.URL).Inc()
	defer a.Metrics.RequestsInFlight.WithLabelValues(upstream.URL).Dec()

	targetPath := c.Path()
	if routeCfg.StripPrefix {
		targetPath = proxy.StripPrefix(c.Path(), routeCfg.PathPrefix)
	}
	target := strings.TrimRight(upstream.URL, "/") + targetPath
	if qs := c.Request().URI().QueryString(); len(qs) > 0 {
		target += "?" + string(qs)
	}

	if routeCfg.TimeoutMs > 0 {
		c.Locals("request_timeout", time.Duration(routeCfg.TimeoutMs)*time.Millisecond)
	}

	start := time.Now()
	cbErr := a.CBManager.Execute(upstream.ID, func() error {
		err := a.Proxy.Forward(c, target)
		lb.Report(upstream, time.Since(start), err == nil)
		return err
	})

	if errors.Is(cbErr, gobreaker.ErrOpenState) || errors.Is(cbErr, gobreaker.ErrTooManyRequests) {
		return fiber.NewError(fiber.StatusServiceUnavailable,
			fmt.Sprintf("upstream circuit open: %s", upstream.URL))
	}
	return cbErr
}

func (a *App) Shutdown(ctx context.Context) error {
	a.healthCtxCancel()
	_ = a.metricsServer.Shutdown(ctx)
	a.Producer.Close(ctx)
	a.Shipper.Close()
	a.DB.Close()
	_ = a.Redis.Close()
	return a.Fiber.ShutdownWithContext(ctx)
}

func buildLogger(level string) (*zap.Logger, error) {
	cfg := zap.NewProductionConfig()
	switch level {
	case "debug":
		cfg.Level.SetLevel(zap.DebugLevel)
	case "warn":
		cfg.Level.SetLevel(zap.WarnLevel)
	case "error":
		cfg.Level.SetLevel(zap.ErrorLevel)
	default:
		cfg.Level.SetLevel(zap.InfoLevel)
	}
	return cfg.Build()
}
