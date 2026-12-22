--liquibase formatted SQL
--changeset student:002-create-outbox-events.sql

CREATE TABLE outbox_events
(
    id           UUID PRIMARY KEY,
    saga_id      UUID         NOT NULL,
    event_type   VARCHAR(64)  NOT NULL,
    payload      TEXT         NOT NULL,
    status       VARCHAR(32)  NOT NULL DEFAULT 'PENDING',
    attempts     INT          NOT NULL DEFAULT 0,
    claimed_at   TIMESTAMPTZ,
    lease_until  TIMESTAMPTZ,
    published_at TIMESTAMPTZ,
    created_at   TIMESTAMPTZ  NOT NULL,
    CONSTRAINT outbox_status_check
        CHECK (status IN ('PENDING', 'PROCESSING', 'PUBLISHED', 'FAILED'))
);

CREATE INDEX idx_outbox_status_created_at
    ON outbox_events (status, created_at);
