package models

// RouteConfig is the resolved route with its associated healthy upstreams
// and service-level metadata. Used by the proxy dispatcher and AI budget middleware.
type RouteConfig struct {
	Route
	ServiceName     string            `json:"service_name"`
	ServiceType     ServiceType       `json:"service_type"`
	Upstreams       []*Upstream       `json:"upstreams"`
	ModelAlias      map[string]string `json:"model_alias,omitempty"`
	TokenBudgetRPM  int               `json:"token_budget_rpm,omitempty"`
	CostPer1kTokens float64           `json:"cost_per_1k_tokens,omitempty"`
	// UpstreamAPIKey is excluded from JSON/Redis cache intentionally.
	// It is populated from the DB on every GetRoute cache miss.
	UpstreamAPIKey string `json:"-"`
}
