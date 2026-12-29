--liquibase formatted SQL
--changeset student:001-create-file-flows.sql

CREATE TABLE file_flows
(
    id             UUID PRIMARY KEY,
    status         VARCHAR(32)  NOT NULL,
    original_path  VARCHAR(512) NOT NULL,
    converted_path VARCHAR(512),
    error_message  VARCHAR(1024),
    created_at     TIMESTAMPTZ  NOT NULL,
    updated_at     TIMESTAMPTZ  NOT NULL,
    CONSTRAINT file_flows_status_check CHECK (status IN ('IN_PROGRESS', 'COMPLETED', 'FAILED'))
);