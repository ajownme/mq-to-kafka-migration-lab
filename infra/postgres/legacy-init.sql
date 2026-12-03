CREATE TABLE records (
  id         BIGSERIAL PRIMARY KEY,
  entity_id  TEXT UNIQUE NOT NULL,
  payload    JSONB NOT NULL DEFAULT '{}',
  version    INT NOT NULL DEFAULT 1,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
INSERT INTO records (entity_id) SELECT 'rec-' || g FROM generate_series(1, 20000) g;
ALTER TABLE records REPLICA IDENTITY FULL;
