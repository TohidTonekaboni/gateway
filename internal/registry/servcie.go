package registry

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"gateway/internal/cache"
	"gateway/internal/models"
	"gateway/pkg/xhash"
)

const routeCacheTTL = 30 * time.Second

var ErrNotFound = errors.New("not found")

type Registry struct {
	db    *pgxpool.Pool
	cache *cache.Cache
}

func New(db *pgxpool.Pool, c *cache.Cache) *Registry {
	return &Registry{db: db, cache: c}
}

// ── Request types ────────────────────────────────────────────────────────────

type CreateServiceRequest struct {
	Name            string                  `json:"name"`
	Type            models.ServiceType      `json:"type"`
	Description     string                  `json:"description"`
	Upstreams       []CreateUpstreamRequest `json:"upstreams"`
	Routes          []CreateRouteRequest    `json:"routes"`
	ModelAlias      map[string]string       `json:"model_alias,omitempty"`
	TokenBudgetRPM  int                     `json:"token_budget_rpm,omitempty"`
	CostPer1kTokens float64                 `json:"cost_per_1k_tokens,omitempty"`
	UpstreamAPIKey  string                  `json:"upstream_api_key,omitempty"`
}

type CreateUpstreamRequest struct {
	URL             string `json:"url"`
	Weight          int    `json:"weight"`
	HealthCheckPath string `json:"health_check_path"`
}

type CreateRouteRequest struct {
	PathPrefix     string   `json:"path_prefix"`
	Methods        []string `json:"methods"`
	StripPrefix    bool     `json:"strip_prefix"`
	AuthRequired   bool     `json:"auth_required"`
	RequiredScopes []string `json:"required_scopes"`
	LBStrategy     string   `json:"lb_strategy"`
	RateLimitRPM   int      `json:"rate_limit_rpm"`
	TimeoutMs      int      `json:"timeout_ms"`
	CORSOrigins    []string `json:"cors_origins"`
	AllowedCIDRs   []string `json:"allowed_cidrs,omitempty"`
}

type CreateTenantRequest struct {
	Name string `json:"name"`
	Tier string `json:"tier"`
}

type CreateAPIKeyRequest struct {
	Scopes    []string   `json:"scopes"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
}

// ── Route resolution ─────────────────────────────────────────────────────────

// GetRoute returns the most specific route whose prefix matches path+method.
// Cache key: route:{METHOD}:{path}, TTL 30 s.
// Note: UpstreamAPIKey is NOT stored in the cache; it is populated from the DB
// on every cache miss to avoid persisting credentials in Redis.
func (r *Registry) GetRoute(ctx context.Context, method, path string) (*models.RouteConfig, error) {
	cacheKey := fmt.Sprintf("route:%s:%s", method, path)

	var cfg models.RouteConfig
	if hit, err := r.cache.GetJSON(ctx, cacheKey, &cfg); err == nil && hit {
		if cfg.ServiceType == models.ServiceTypeAI {
			key, err := r.fetchUpstreamAPIKey(ctx, cfg.Route.ServiceID)
			if err == nil {
				cfg.UpstreamAPIKey = key
			}
		}
		return &cfg, nil
	}

	var rt models.Route
	var modelAliasJSON []byte
	err := r.db.QueryRow(ctx, `
		SELECT r.id, r.service_id, r.path_prefix, r.methods, r.strip_prefix,
		       r.auth_required, r.required_scopes, r.lb_strategy, r.rate_limit_rpm,
		       r.timeout_ms, r.cors_origins, r.allowed_cidrs, r.created_at,
		       s.name, s.type, s.model_alias, s.token_budget_rpm, s.cost_per_1k_tokens,
		       s.upstream_api_key
		FROM routes r
		JOIN services s ON r.service_id = s.id
		WHERE ($1 = r.path_prefix OR $1 LIKE (r.path_prefix || '/%'))
		  AND $2 = ANY(r.methods)
		ORDER BY length(r.path_prefix) DESC
		LIMIT 1
	`, path, method).Scan(
		&rt.ID, &rt.ServiceID, &rt.PathPrefix, &rt.Methods, &rt.StripPrefix,
		&rt.AuthRequired, &rt.RequiredScopes, &rt.LBStrategy, &rt.RateLimitRPM,
		&rt.TimeoutMs, &rt.CORSOrigins, &rt.AllowedCIDRs, &rt.CreatedAt,
		&cfg.ServiceName, &cfg.ServiceType,
		&modelAliasJSON, &cfg.TokenBudgetRPM, &cfg.CostPer1kTokens,
		&cfg.UpstreamAPIKey,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get route: %w", err)
	}
	cfg.Route = rt

	if len(modelAliasJSON) > 0 {
		_ = json.Unmarshal(modelAliasJSON, &cfg.ModelAlias)
	}

	upstreams, err := r.listUpstreamsByService(ctx, rt.ServiceID, true)
	if err != nil {
		return nil, err
	}
	cfg.Upstreams = upstreams

	_ = r.cache.SetJSON(ctx, cacheKey, cfg, routeCacheTTL)
	return &cfg, nil
}

func (r *Registry) fetchUpstreamAPIKey(ctx context.Context, serviceID string) (string, error) {
	var key string
	err := r.db.QueryRow(ctx,
		`SELECT upstream_api_key FROM services WHERE id = $1`, serviceID,
	).Scan(&key)
	if err != nil {
		return "", fmt.Errorf("fetch upstream_api_key: %w", err)
	}
	return key, nil
}

// ── Service CRUD ─────────────────────────────────────────────────────────────

func (r *Registry) CreateService(ctx context.Context, req CreateServiceRequest) (*models.Service, error) {
	if req.Type == "" {
		req.Type = models.ServiceTypeBackend
	}
	if req.ModelAlias == nil {
		req.ModelAlias = map[string]string{}
	}

	aliasJSON, err := json.Marshal(req.ModelAlias)
	if err != nil {
		return nil, fmt.Errorf("marshal model_alias: %w", err)
	}

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	var svc models.Service
	var modelAliasJSON []byte
	err = tx.QueryRow(ctx,
		`INSERT INTO services(name, type, description, model_alias, token_budget_rpm, cost_per_1k_tokens, upstream_api_key)
		 VALUES($1, $2, $3, $4, $5, $6, $7)
		 RETURNING id, name, type, description, model_alias, token_budget_rpm, cost_per_1k_tokens, created_at`,
		req.Name, req.Type, req.Description,
		aliasJSON, req.TokenBudgetRPM, req.CostPer1kTokens, req.UpstreamAPIKey,
	).Scan(&svc.ID, &svc.Name, &svc.Type, &svc.Description,
		&modelAliasJSON, &svc.TokenBudgetRPM, &svc.CostPer1kTokens, &svc.CreatedAt)
	if err != nil {
		return nil, fmt.Errorf("insert service: %w", err)
	}
	if len(modelAliasJSON) > 0 {
		_ = json.Unmarshal(modelAliasJSON, &svc.ModelAlias)
	}

	for _, u := range req.Upstreams {
		if u.Weight == 0 {
			u.Weight = 100
		}
		if u.HealthCheckPath == "" {
			u.HealthCheckPath = "/healthz"
		}
		up := &models.Upstream{}
		err = tx.QueryRow(ctx,
			`INSERT INTO upstreams(service_id, url, weight, health_check_path) VALUES($1, $2, $3, $4)
			 RETURNING id, service_id, url, weight, health_check_path, is_healthy, created_at`,
			svc.ID, u.URL, u.Weight, u.HealthCheckPath,
		).Scan(&up.ID, &up.ServiceID, &up.URL, &up.Weight, &up.HealthCheckPath, &up.IsHealthy, &up.CreatedAt)
		if err != nil {
			return nil, fmt.Errorf("insert upstream: %w", err)
		}
		svc.Upstreams = append(svc.Upstreams, up)
	}

	for _, ro := range req.Routes {
		if len(ro.Methods) == 0 {
			ro.Methods = []string{"GET", "POST", "PUT", "DELETE", "PATCH"}
		}
		if ro.LBStrategy == "" {
			ro.LBStrategy = "round_robin"
		}
		if ro.RateLimitRPM == 0 {
			ro.RateLimitRPM = 1000
		}
		if ro.TimeoutMs == 0 {
			ro.TimeoutMs = 30000
		}
		if ro.RequiredScopes == nil {
			ro.RequiredScopes = []string{}
		}
		if ro.CORSOrigins == nil {
			ro.CORSOrigins = []string{}
		}
		if ro.AllowedCIDRs == nil {
			ro.AllowedCIDRs = []string{}
		}

		rt := &models.Route{}
		err = tx.QueryRow(ctx,
			`INSERT INTO routes(service_id, path_prefix, methods, strip_prefix, auth_required,
			  required_scopes, lb_strategy, rate_limit_rpm, timeout_ms, cors_origins, allowed_cidrs)
			 VALUES($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
			 RETURNING id, service_id, path_prefix, methods, strip_prefix, auth_required,
			           required_scopes, lb_strategy, rate_limit_rpm, timeout_ms, cors_origins, allowed_cidrs, created_at`,
			svc.ID, ro.PathPrefix, ro.Methods, ro.StripPrefix, ro.AuthRequired,
			ro.RequiredScopes, ro.LBStrategy, ro.RateLimitRPM, ro.TimeoutMs, ro.CORSOrigins,
			ro.AllowedCIDRs,
		).Scan(&rt.ID, &rt.ServiceID, &rt.PathPrefix, &rt.Methods, &rt.StripPrefix,
			&rt.AuthRequired, &rt.RequiredScopes, &rt.LBStrategy, &rt.RateLimitRPM,
			&rt.TimeoutMs, &rt.CORSOrigins, &rt.AllowedCIDRs, &rt.CreatedAt)
		if err != nil {
			return nil, fmt.Errorf("insert route: %w", err)
		}
		svc.Routes = append(svc.Routes, rt)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit: %w", err)
	}

	r.invalidateRouteCache(ctx)
	return &svc, nil
}

func (r *Registry) ListServices(ctx context.Context) ([]*models.Service, error) {
	rows, err := r.db.Query(ctx, `
		SELECT id, name, type, description, model_alias, token_budget_rpm, cost_per_1k_tokens, created_at
		FROM services ORDER BY name`)
	if err != nil {
		return nil, fmt.Errorf("list services: %w", err)
	}
	defer rows.Close()

	var services []*models.Service
	for rows.Next() {
		svc := &models.Service{}
		var modelAliasJSON []byte
		if err := rows.Scan(&svc.ID, &svc.Name, &svc.Type, &svc.Description,
			&modelAliasJSON, &svc.TokenBudgetRPM, &svc.CostPer1kTokens, &svc.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan service: %w", err)
		}
		if len(modelAliasJSON) > 0 {
			_ = json.Unmarshal(modelAliasJSON, &svc.ModelAlias)
		}
		services = append(services, svc)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	for _, svc := range services {
		svc.Upstreams, _ = r.listUpstreamsByService(ctx, svc.ID, false)
		svc.Routes, _ = r.listRoutesByService(ctx, svc.ID)
	}
	return services, nil
}

func (r *Registry) GetService(ctx context.Context, id string) (*models.Service, error) {
	svc := &models.Service{}
	var modelAliasJSON []byte
	err := r.db.QueryRow(ctx,
		`SELECT id, name, type, description, model_alias, token_budget_rpm, cost_per_1k_tokens, created_at
		 FROM services WHERE id = $1`, id,
	).Scan(&svc.ID, &svc.Name, &svc.Type, &svc.Description,
		&modelAliasJSON, &svc.TokenBudgetRPM, &svc.CostPer1kTokens, &svc.CreatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get service: %w", err)
	}
	if len(modelAliasJSON) > 0 {
		_ = json.Unmarshal(modelAliasJSON, &svc.ModelAlias)
	}
	svc.Upstreams, _ = r.listUpstreamsByService(ctx, svc.ID, false)
	svc.Routes, _ = r.listRoutesByService(ctx, svc.ID)
	return svc, nil
}

func (r *Registry) DeleteService(ctx context.Context, id string) error {
	tag, err := r.db.Exec(ctx, `DELETE FROM services WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete service: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	r.invalidateRouteCache(ctx)
	return nil
}

func (r *Registry) UpdateUpstreamHealth(ctx context.Context, id string, healthy bool) error {
	tag, err := r.db.Exec(ctx, `UPDATE upstreams SET is_healthy = $1 WHERE id = $2`, healthy, id)
	if err != nil {
		return fmt.Errorf("update upstream health: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	r.invalidateRouteCache(ctx)
	return nil
}

// ── Tenant ───────────────────────────────────────────────────────────────────

func (r *Registry) CreateTenant(ctx context.Context, req CreateTenantRequest) (*models.Tenant, error) {
	if req.Tier == "" {
		req.Tier = "standard"
	}
	var t models.Tenant
	err := r.db.QueryRow(ctx,
		`INSERT INTO tenants(name, tier) VALUES($1, $2) RETURNING id, name, tier, created_at`,
		req.Name, req.Tier,
	).Scan(&t.ID, &t.Name, &t.Tier, &t.CreatedAt)
	if err != nil {
		return nil, fmt.Errorf("create tenant: %w", err)
	}
	return &t, nil
}

// ── API Keys ─────────────────────────────────────────────────────────────────

func (r *Registry) CreateAPIKey(ctx context.Context, tenantID string, req CreateAPIKeyRequest) (*models.APIKey, string, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return nil, "", fmt.Errorf("generate key: %w", err)
	}
	rawKey := base64.RawURLEncoding.EncodeToString(raw)
	keyHash := xhash.Hash(rawKey)

	if req.Scopes == nil {
		req.Scopes = []string{}
	}

	var key models.APIKey
	err := r.db.QueryRow(ctx,
		`INSERT INTO api_keys(tenant_id, key_hash, scopes, expires_at)
		 VALUES($1, $2, $3, $4)
		 RETURNING id, tenant_id, key_hash, scopes, expires_at, revoked, created_at`,
		tenantID, keyHash, req.Scopes, req.ExpiresAt,
	).Scan(&key.ID, &key.TenantID, &key.KeyHash, &key.Scopes, &key.ExpiresAt, &key.Revoked, &key.CreatedAt)
	if err != nil {
		return nil, "", fmt.Errorf("insert api_key: %w", err)
	}
	return &key, rawKey, nil
}

func (r *Registry) RevokeAPIKey(ctx context.Context, id string) error {
	tag, err := r.db.Exec(ctx, `UPDATE api_keys SET revoked = true WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("revoke api_key: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// ── internal helpers ─────────────────────────────────────────────────────────

func (r *Registry) invalidateRouteCache(ctx context.Context) {
	_ = r.cache.DeleteByPattern(ctx, "route:*")
}

func (r *Registry) listUpstreamsByService(ctx context.Context, serviceID string, healthyOnly bool) ([]*models.Upstream, error) {
	q := `SELECT id, service_id, url, weight, health_check_path, is_healthy, created_at
	      FROM upstreams WHERE service_id = $1`
	if healthyOnly {
		q += " AND is_healthy = true"
	}
	q += " ORDER BY weight DESC"

	rows, err := r.db.Query(ctx, q, serviceID)
	if err != nil {
		return nil, fmt.Errorf("list upstreams: %w", err)
	}
	defer rows.Close()

	var ups []*models.Upstream
	for rows.Next() {
		u := &models.Upstream{}
		if err := rows.Scan(&u.ID, &u.ServiceID, &u.URL, &u.Weight, &u.HealthCheckPath, &u.IsHealthy, &u.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan upstream: %w", err)
		}
		ups = append(ups, u)
	}
	return ups, rows.Err()
}

func (r *Registry) listRoutesByService(ctx context.Context, serviceID string) ([]*models.Route, error) {
	rows, err := r.db.Query(ctx, `
		SELECT id, service_id, path_prefix, methods, strip_prefix, auth_required,
		       required_scopes, lb_strategy, rate_limit_rpm, timeout_ms, cors_origins, allowed_cidrs, created_at
		FROM routes WHERE service_id = $1 ORDER BY path_prefix`, serviceID)
	if err != nil {
		return nil, fmt.Errorf("list routes: %w", err)
	}
	defer rows.Close()

	var rts []*models.Route
	for rows.Next() {
		rt := &models.Route{}
		if err := rows.Scan(&rt.ID, &rt.ServiceID, &rt.PathPrefix, &rt.Methods, &rt.StripPrefix,
			&rt.AuthRequired, &rt.RequiredScopes, &rt.LBStrategy, &rt.RateLimitRPM,
			&rt.TimeoutMs, &rt.CORSOrigins, &rt.AllowedCIDRs, &rt.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan route: %w", err)
		}
		rts = append(rts, rt)
	}
	return rts, rows.Err()
}
