CREATE TABLE records (
  id          BIGSERIAL PRIMARY KEY,
  entity_id   TEXT UNIQUE NOT NULL,
  payload     JSONB NOT NULL DEFAULT '{}',
  version     INT NOT NULL DEFAULT 0,
  origin      TEXT NOT NULL DEFAULT 'legacy', -- which system wrote this version (echo guard, S09)
  apply_count INT NOT NULL DEFAULT 0,   -- lets us observe double-apply when the consumer is not idempotent
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- Transactional outbox for the reverse lane (B3): the modern app writes a record and its event in
-- one transaction, and a relay publishes the events. No dual write to the DB and Kafka.
CREATE TABLE outbox (
  id         BIGSERIAL PRIMARY KEY,
  event      JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
