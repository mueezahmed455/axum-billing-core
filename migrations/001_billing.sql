-- Companion PostgreSQL schema for axum-billing-core.
-- All monetary values are signed 64-bit minor units (e.g. cents) to avoid floating-point drift.

CREATE TABLE customers (
    id          TEXT PRIMARY KEY,
    external_id TEXT UNIQUE,
    email       TEXT NOT NULL,
    currency    CHAR(3) NOT NULL DEFAULT 'USD',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE subscriptions (
    id                   TEXT PRIMARY KEY,
    customer_id          TEXT NOT NULL REFERENCES customers (id),
    plan_code            TEXT NOT NULL,
    status               TEXT NOT NULL CHECK (status IN ('trialing', 'active', 'past_due', 'canceled', 'unpaid')),
    unit_price_minor     BIGINT NOT NULL CHECK (unit_price_minor >= 0),
    currency             CHAR(3) NOT NULL DEFAULT 'USD',
    period_secs          BIGINT NOT NULL CHECK (period_secs > 0),
    current_period_start TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    current_period_end   TIMESTAMPTZ NOT NULL,
    canceled_at          TIMESTAMPTZ,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_subscriptions_customer_status
    ON subscriptions (customer_id, status);

CREATE TABLE invoices (
    id              BIGSERIAL PRIMARY KEY,
    subscription_id TEXT NOT NULL REFERENCES subscriptions (id),
    customer_id     TEXT NOT NULL REFERENCES customers (id),
    idempotency_key TEXT NOT NULL UNIQUE,
    amount_minor    BIGINT NOT NULL,
    currency        CHAR(3) NOT NULL DEFAULT 'USD',
    status          TEXT NOT NULL CHECK (status IN ('draft', 'open', 'paid', 'void', 'uncollectible')),
    description     TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_invoices_subscription
    ON invoices (subscription_id, created_at DESC);

CREATE TABLE webhook_events (
    id                BIGSERIAL PRIMARY KEY,
    provider          TEXT NOT NULL,
    provider_event_id TEXT NOT NULL UNIQUE,
    idempotency_key   TEXT NOT NULL UNIQUE,
    event_type        TEXT NOT NULL,
    payload           JSONB NOT NULL,
    processed_at      TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE outbox_events (
    id           BIGSERIAL PRIMARY KEY,
    aggregate_id TEXT NOT NULL,
    event_type   TEXT NOT NULL,
    payload      JSONB NOT NULL,
    status       TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'leased', 'acked', 'dead_letter')),
    attempts     INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts INTEGER NOT NULL DEFAULT 3 CHECK (max_attempts > 0),
    available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    leased_until TIMESTAMPTZ,
    last_error   TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    acked_at     TIMESTAMPTZ
);

-- Supports relay polling with:
--   SELECT ... FROM outbox_events
--   WHERE (status = 'pending' AND available_at <= NOW())
--      OR (status = 'leased' AND leased_until <= NOW())
--   ORDER BY available_at, id
--   LIMIT $1
--   FOR UPDATE SKIP LOCKED;
CREATE INDEX idx_outbox_pending_poll
    ON outbox_events (available_at, id)
    WHERE status = 'pending';

CREATE INDEX idx_outbox_leased_expiry
    ON outbox_events (leased_until, id)
    WHERE status = 'leased';
