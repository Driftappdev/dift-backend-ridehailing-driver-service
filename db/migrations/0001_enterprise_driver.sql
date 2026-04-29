CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE IF NOT EXISTS drivers (
    id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    current_job_id TEXT NULL,
    version BIGINT NOT NULL DEFAULT 1,
    last_updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    name TEXT NOT NULL DEFAULT '',
    vehicle_id TEXT NOT NULL DEFAULT '',
    phone_number TEXT NOT NULL DEFAULT '',
    rating DOUBLE PRECISION NOT NULL DEFAULT 5.0,
    total_trips BIGINT NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_drivers_status ON drivers(status);

CREATE TABLE IF NOT EXISTS driver_jobs (
    id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    passenger_id TEXT NOT NULL,
    driver_id TEXT NULL,
    pickup_lat DOUBLE PRECISION NOT NULL,
    pickup_lng DOUBLE PRECISION NOT NULL,
    drop_lat DOUBLE PRECISION NOT NULL,
    drop_lng DOUBLE PRECISION NOT NULL,
    offered_at TIMESTAMPTZ NOT NULL,
    accepted_at TIMESTAMPTZ NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    estimated_fare DOUBLE PRECISION NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_driver_jobs_order_id ON driver_jobs(order_id);
CREATE INDEX IF NOT EXISTS idx_driver_jobs_driver_id ON driver_jobs(driver_id);
CREATE INDEX IF NOT EXISTS idx_driver_jobs_expires_at ON driver_jobs(expires_at);

CREATE TABLE IF NOT EXISTS driver_outbox_events (
    id UUID PRIMARY KEY,
    aggregate_id TEXT NOT NULL,
    aggregate_type TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    headers JSONB NOT NULL DEFAULT '{}'::jsonb,
    idempotency_key TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ NULL,
    retry_count INT NOT NULL DEFAULT 0,
    last_error TEXT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_driver_outbox_idempotency ON driver_outbox_events(idempotency_key);
CREATE INDEX IF NOT EXISTS idx_driver_outbox_unpublished ON driver_outbox_events(created_at) WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS driver_inbox_events (
    event_id TEXT PRIMARY KEY,
    source_service TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed_at TIMESTAMPTZ NULL,
    status TEXT NOT NULL DEFAULT 'RECEIVED',
    error_message TEXT NULL
);

CREATE INDEX IF NOT EXISTS idx_driver_inbox_status ON driver_inbox_events(status, received_at);
