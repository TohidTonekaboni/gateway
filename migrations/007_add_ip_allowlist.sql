-- P13: Per-route CIDR-based IP allowlist for network-level access control.
ALTER TABLE routes ADD COLUMN IF NOT EXISTS allowed_cidrs TEXT[] NOT NULL DEFAULT '{}';
