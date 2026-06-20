package models

import "time"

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
	Timestamp   time.Time `json:"timestamp"`
}
