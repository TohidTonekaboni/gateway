package auth

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"gateway/internal/cache"
	"gateway/pkg/xhash"
)

var (
	ErrAPIKeyNotFound = errors.New("api key not found")
	ErrAPIKeyRevoked  = errors.New("api key revoked")
	ErrAPIKeyExpired  = errors.New("api key expired")
)

type apiKeyRecord struct {
	ID        string     `json:"id"`
	TenantID  string     `json:"tenant_id"`
	Scopes    []string   `json:"scopes"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	Revoked   bool       `json:"revoked"`
}

// APIKeyService resolves raw API keys to Claims via Redis cache + PostgreSQL fallback.
type APIKeyService struct {
	db    *pgxpool.Pool
	cache *cache.Cache
}

func NewAPIKeyService(db *pgxpool.Pool, c *cache.Cache) *APIKeyService {
	return &APIKeyService{db: db, cache: c}
}

// Lookup hashes the raw key and resolves its metadata.
func (s *APIKeyService) Lookup(ctx context.Context, rawKey string) (*Claims, error) {
	hash := xhash.Hash(rawKey)
	cacheKey := "apikey:" + hash

	var rec apiKeyRecord
	if hit, _ := s.cache.GetJSON(ctx, cacheKey, &rec); hit {
		return validateRecord(&rec)
	}

	err := s.db.QueryRow(ctx,
		`SELECT id, tenant_id, scopes, expires_at, revoked
		 FROM api_keys WHERE key_hash = $1`, hash,
	).Scan(&rec.ID, &rec.TenantID, &rec.Scopes, &rec.ExpiresAt, &rec.Revoked)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrAPIKeyNotFound
		}
		return nil, fmt.Errorf("api key lookup: %w", err)
	}

	// Cache the record regardless of revocation so we don't hammer PG on every bad key.
	_ = s.cache.SetJSON(ctx, cacheKey, rec, 60*time.Second)
	return validateRecord(&rec)
}

func validateRecord(rec *apiKeyRecord) (*Claims, error) {
	if rec.Revoked {
		return nil, ErrAPIKeyRevoked
	}
	if rec.ExpiresAt != nil && time.Now().After(*rec.ExpiresAt) {
		return nil, ErrAPIKeyExpired
	}
	return &Claims{
		Subject:    rec.TenantID,
		TenantID:   rec.TenantID,
		Scopes:     rec.Scopes,
		AuthMethod: "apikey",
	}, nil
}
