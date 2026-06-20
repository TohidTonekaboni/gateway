package models

import "time"

type ServiceType string

const (
	ServiceTypeBackend ServiceType = "backend"
	ServiceTypeAI      ServiceType = "ai"
)

type Service struct {
	ID              string            `json:"id"`
	Name            string            `json:"name"`
	Type            ServiceType       `json:"type"`
	Description     string            `json:"description"`
	ModelAlias      map[string]string `json:"model_alias,omitempty"`
	TokenBudgetRPM  int               `json:"token_budget_rpm,omitempty"`
	CostPer1kTokens float64           `json:"cost_per_1k_tokens,omitempty"`
	UpstreamAPIKey  string            `json:"-"` // never serialised in API responses
	CreatedAt       time.Time         `json:"created_at"`
	Upstreams       []*Upstream       `json:"upstreams,omitempty"`
	Routes          []*Route          `json:"routes,omitempty"`
}

type Upstream struct {
	ID              string    `json:"id"`
	ServiceID       string    `json:"service_id"`
	URL             string    `json:"url"`
	Weight          int       `json:"weight"`
	HealthCheckPath string    `json:"health_check_path"`
	IsHealthy       bool      `json:"is_healthy"`
	CreatedAt       time.Time `json:"created_at"`
}

type Route struct {
	ID             string    `json:"id"`
	ServiceID      string    `json:"service_id"`
	PathPrefix     string    `json:"path_prefix"`
	Methods        []string  `json:"methods"`
	StripPrefix    bool      `json:"strip_prefix"`
	AuthRequired   bool      `json:"auth_required"`
	RequiredScopes []string  `json:"required_scopes"`
	LBStrategy     string    `json:"lb_strategy"`
	RateLimitRPM   int       `json:"rate_limit_rpm"`
	TimeoutMs      int       `json:"timeout_ms"`
	CORSOrigins    []string  `json:"cors_origins"`
	AllowedCIDRs   []string  `json:"allowed_cidrs,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
}
