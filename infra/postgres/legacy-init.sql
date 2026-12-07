CREATE TABLE records (
  id         BIGSERIAL PRIMARY KEY,
  entity_id  TEXT UNIQUE NOT NULL,
  payload    JSONB NOT NULL DEFAULT '{}',
  version    INT NOT NULL DEFAULT 1,
  origin     TEXT NOT NULL DEFAULT 'legacy',   -- which system wrote this version (echo guard, S09)
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  -- A legacy business rule the modern system does not have: the source of S07 rejections.
  CONSTRAINT legacy_status_rule CHECK (payload->>'status' IS NULL OR payload->>'status' IN ('active', 'closed'))
);
INSERT INTO records (entity_id) SELECT 'rec-' || g FROM generate_series(1, 20000) g;
ALTER TABLE records REPLICA IDENTITY FULL;
