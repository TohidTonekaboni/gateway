package events

import "time"

const (
	TopicAccess  = "gateway.access"
	TopicAuth    = "gateway.auth"
	TopicErrors  = "gateway.errors"
	TopicAIUsage = "gateway.ai.usage"
	TopicAdmin   = "gateway.admin"
)

// AccessEvent is published at position 11 (Logger) for every proxied request.
type AccessEvent struct {
	RequestID   string    `json:"request_id"`
	TenantID    string    `json:"tenant_id"`
	Method      string    `json:"method"`
	Path        string    `json:"path"`
	Upstream    string    `json:"upstream"`
	StatusCode  int       `json:"status_code"`
	LatencyMs   int64     `json:"latency_ms"`
	RateLimited bool      `json:"rate_limited"`
	AuthMethod  string    `json:"auth_method"`
	UserAgent   string    `json:"user_agent"`
	ClientIP    string    `json:"client_ip"`
	Timestamp   time.Time `json:"timestamp"`
}

// AuthEvent is published on every auth failure (position 6: Auth middleware).
type AuthEvent struct {
	RequestID string    `json:"request_id"`
	TenantID  string    `json:"tenant_id"`
	Method    string    `json:"method"`
	Path      string    `json:"path"`
	Reason    string    `json:"reason"`
	Timestamp time.Time `json:"timestamp"`
}

// ErrorEvent is published when an upstream returns a 5xx status (position 11).
type ErrorEvent struct {
	RequestID  string    `json:"request_id"`
	TenantID   string    `json:"tenant_id"`
	Method     string    `json:"method"`
	Path       string    `json:"path"`
	Upstream   string    `json:"upstream"`
	StatusCode int       `json:"status_code"`
	Error      string    `json:"error,omitempty"`
	ClientIP   string    `json:"client_ip"`
	Timestamp  time.Time `json:"timestamp"`
}

// AIUsageEvent is published after AI service requests (P11: AI Routing).
type AIUsageEvent struct {
	RequestID        string    `json:"request_id"`
	TenantID         string    `json:"tenant_id"`
	Model            string    `json:"model"`
	PromptTokens     int       `json:"prompt_tokens"`
	CompletionTokens int       `json:"completion_tokens"`
	CostUSD          float64   `json:"cost_usd"`
	Timestamp        time.Time `json:"timestamp"`
}

// AdminEvent is published after each admin API mutation.
type AdminEvent struct {
	RequestID  string    `json:"request_id"`
	Actor      string    `json:"actor"`
	Action     string    `json:"action"`
	ResourceID string    `json:"resource_id"`
	Timestamp  time.Time `json:"timestamp"`
}
