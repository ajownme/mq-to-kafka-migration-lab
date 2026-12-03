CREATE TABLE records (
  id          BIGSERIAL PRIMARY KEY,
  entity_id   TEXT UNIQUE NOT NULL,
  payload     JSONB NOT NULL DEFAULT '{}',
  version     INT NOT NULL DEFAULT 0,
  apply_count INT NOT NULL DEFAULT 0,   -- lets us observe double-apply when the consumer is not idempotent
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
