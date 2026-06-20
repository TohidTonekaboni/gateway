-- AI routing fields: model aliasing, token budget, cost tracking, upstream credential
ALTER TABLE services ADD COLUMN IF NOT EXISTS model_alias       JSONB          NOT NULL DEFAULT '{}';
ALTER TABLE services ADD COLUMN IF NOT EXISTS token_budget_rpm  INT            NOT NULL DEFAULT 0;
ALTER TABLE services ADD COLUMN IF NOT EXISTS cost_per_1k_tokens NUMERIC(10,6) NOT NULL DEFAULT 0;
ALTER TABLE services ADD COLUMN IF NOT EXISTS upstream_api_key  TEXT           NOT NULL DEFAULT '';
