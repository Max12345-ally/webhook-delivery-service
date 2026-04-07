CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- Delivery status enum
CREATE TYPE delivery_status AS ENUM ('pending', 'delivering', 'succeeded', 'failed');

-- Registered webhook endpoints
CREATE TABLE webhooks (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    url         TEXT NOT NULL,
    secret      TEXT NOT NULL,
    event_types TEXT[] NOT NULL DEFAULT '{}',
    active      BOOLEAN NOT NULL DEFAULT true,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_webhooks_active_event_types ON webhooks USING GIN (event_types) WHERE active = true;

-- Ingested events
CREATE TABLE events (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key TEXT NOT NULL,
    event_type      TEXT NOT NULL,
    payload         JSONB NOT NULL DEFAULT '{}',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT uq_events_idempotency_key UNIQUE (idempotency_key)
);

CREATE INDEX idx_events_event_type ON events (event_type);

-- Fan-out delivery records: one per (event, webhook) pair
CREATE TABLE deliveries (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id       UUID NOT NULL REFERENCES events(id),
    webhook_id     UUID NOT NULL REFERENCES webhooks(id),
    status         delivery_status NOT NULL DEFAULT 'pending',
    attempt_count  INT NOT NULL DEFAULT 0,
    max_retries    INT NOT NULL DEFAULT 6,
    next_retry_at  TIMESTAMPTZ,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT uq_deliveries_event_webhook UNIQUE (event_id, webhook_id)
);

CREATE INDEX idx_deliveries_retry ON deliveries (next_retry_at)
    WHERE status = 'failed' AND next_retry_at IS NOT NULL;

CREATE INDEX idx_deliveries_status ON deliveries (status)
    WHERE status IN ('pending', 'delivering');

CREATE INDEX idx_deliveries_webhook_id ON deliveries (webhook_id);
CREATE INDEX idx_deliveries_event_id ON deliveries (event_id);

-- Append-only log of delivery attempts
CREATE TABLE delivery_attempts (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    delivery_id   UUID NOT NULL REFERENCES deliveries(id),
    attempt_num   INT NOT NULL,
    status_code   INT,
    response_body TEXT,
    error         TEXT,
    latency_ms    INT NOT NULL DEFAULT 0,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_delivery_attempts_delivery_id ON delivery_attempts (delivery_id);
