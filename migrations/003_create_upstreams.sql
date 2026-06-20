CREATE TABLE IF NOT EXISTS upstreams (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    service_id        UUID NOT NULL REFERENCES services(id) ON DELETE CASCADE,
    url               TEXT NOT NULL,
    weight            INT NOT NULL DEFAULT 100,
    health_check_path TEXT NOT NULL DEFAULT '/healthz',
    is_healthy        BOOL NOT NULL DEFAULT true,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);