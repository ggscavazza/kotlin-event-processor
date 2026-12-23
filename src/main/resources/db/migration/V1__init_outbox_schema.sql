CREATE TABLE fleet_events (
    id UUID PRIMARY KEY,
    vehicle_id VARCHAR(64) NOT NULL,
    event_type VARCHAR(40) NOT NULL,
    severity VARCHAR(20) NOT NULL,
    payload_json TEXT NOT NULL,
    idempotency_key VARCHAR(128) NOT NULL UNIQUE,
    correlation_id VARCHAR(64) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE outbox_events (
    id UUID PRIMARY KEY,
    aggregate_id UUID NOT NULL REFERENCES fleet_events(id) ON DELETE CASCADE,
    topic VARCHAR(120) NOT NULL,
    payload_json TEXT NOT NULL,
    correlation_id VARCHAR(64) NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    attempts INT NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ
);
CREATE INDEX idx_outbox_status_created ON outbox_events(status, created_at);

CREATE TABLE processed_events (
    idempotency_key VARCHAR(128) PRIMARY KEY,
    event_id UUID NOT NULL,
    correlation_id VARCHAR(64) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE dead_letter_events (
    id UUID PRIMARY KEY,
    event_id UUID NOT NULL,
    idempotency_key VARCHAR(128) NOT NULL,
    correlation_id VARCHAR(64) NOT NULL,
    payload_json TEXT NOT NULL,
    reason TEXT NOT NULL,
    attempts INT NOT NULL DEFAULT 0,
    status VARCHAR(20) NOT NULL DEFAULT 'OPEN',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    reprocessed_at TIMESTAMPTZ
);
CREATE INDEX idx_dlq_status ON dead_letter_events(status, created_at DESC);
