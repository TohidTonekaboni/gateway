package models

import "time"

type TenantTier string

const (
	TenantTierStandard   TenantTier = "standard"
	TenantTierPremium    TenantTier = "premium"
	TenantTierEnterprise TenantTier = "enterprise"
)

type Tenant struct {
	ID        string     `json:"id"`
	Name      string     `json:"name"`
	Tier      TenantTier `json:"tier"`
	CreatedAt time.Time  `json:"created_at"`
}
