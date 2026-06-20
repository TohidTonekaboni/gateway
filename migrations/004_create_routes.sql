CREATE TABLE IF NOT EXISTS routes (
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
);