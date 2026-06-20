package app

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// migrations are applied in order; version index = position + 1.
var migrations = []string{
	`CREATE TABLE IF NOT EXISTS tenants (
		id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
		name       TEXT NOT NULL UNIQUE,
		tier       TEXT NOT NULL DEFAULT 'standard',
		created_at TIMESTAMPTZ NOT NULL DEFAULT now()
	)`,

	`CREATE TABLE IF NOT EXISTS services (
		id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
		name        TEXT NOT NULL UNIQUE,
		type        TEXT NOT NULL,
		description TEXT,
		created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
	)`,

	`CREATE TABLE IF NOT EXISTS upstreams (
		id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
		service_id        UUID NOT NULL REFERENCES services(id) ON DELETE CASCADE,
		url               TEXT NOT NULL,
		weight            INT NOT NULL DEFAULT 100,
		health_check_path TEXT NOT NULL DEFAULT '/healthz',
		is_healthy        BOOL NOT NULL DEFAULT true,
		created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
	)`,

	`CREATE TABLE IF NOT EXISTS routes (
		id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
		service_id      UUID NOT NULL REFERENCES services(id) ON DELETE CASCADE,
		path_prefix     TEXT NOT NULL,
		methods         TEXT[] NOT NULL DEFAULT '{GET,POST,PUT,DELETE,PATCH}',
		strip_prefix    BOOL NOT NULL DEFAULT false,
		auth_required   BOOL NOT NULL DEFAULT true,
		required_scopes TEXT[] NOT NULL DEFAULT '{}',
		lb_strategy     TEXT NOT NULL DEFAULT 'round_robin',
		rate_limit_rpm  INT NOT NULL DEFAULT 1000,
		timeout_ms      INT NOT NULL DEFAULT 30000,
		cors_origins    TEXT[] NOT NULL DEFAULT '{}',
		created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
		UNIQUE(path_prefix, methods)
	)`,

	`CREATE TABLE IF NOT EXISTS api_keys (
		id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
		tenant_id  UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
		key_hash   TEXT NOT NULL UNIQUE,
		scopes     TEXT[] NOT NULL DEFAULT '{}',
		expires_at TIMESTAMPTZ,
		revoked    BOOL NOT NULL DEFAULT false,
		created_at TIMESTAMPTZ NOT NULL DEFAULT now()
	)`,

	// v6: AI routing fields
	`ALTER TABLE services ADD COLUMN IF NOT EXISTS model_alias        JSONB         NOT NULL DEFAULT '{}';
	 ALTER TABLE services ADD COLUMN IF NOT EXISTS token_budget_rpm   INT           NOT NULL DEFAULT 0;
	 ALTER TABLE services ADD COLUMN IF NOT EXISTS cost_per_1k_tokens NUMERIC(10,6) NOT NULL DEFAULT 0;
	 ALTER TABLE services ADD COLUMN IF NOT EXISTS upstream_api_key   TEXT          NOT NULL DEFAULT ''`,

	// v7: per-route CIDR allowlist
	`ALTER TABLE routes ADD COLUMN IF NOT EXISTS allowed_cidrs TEXT[] NOT NULL DEFAULT '{}'`,
}

func runMigrations(ctx context.Context, db *pgxpool.Pool) error {
	_, err := db.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version    INT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)
	`)
	if err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}

	for i, sql := range migrations {
		version := i + 1

		var exists bool
		if err := db.QueryRow(ctx,
			"SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = $1)", version,
		).Scan(&exists); err != nil {
			return fmt.Errorf("check migration %d: %w", version, err)
		}
		if exists {
			continue
		}

		if _, err := db.Exec(ctx, sql); err != nil {
			return fmt.Errorf("run migration %d: %w", version, err)
		}
		if _, err := db.Exec(ctx,
			"INSERT INTO schema_migrations(version) VALUES($1)", version,
		); err != nil {
			return fmt.Errorf("record migration %d: %w", version, err)
		}
	}
	return nil
}
