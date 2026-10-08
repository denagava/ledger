-- +goose Up
CREATE TABLE idempotency_keys (
    endpoint       text        NOT NULL,
    key            text        NOT NULL CHECK (length(key) BETWEEN 1 AND 255),
    request_hash   bytea       NOT NULL CHECK (length(request_hash) = 32),
    status         text        NOT NULL
                   CHECK (status IN ('in_progress', 'succeeded', 'failed')),
    response_code  int,
    response_body  jsonb,
    transaction_id uuid        REFERENCES transactions (id),
    created_at     timestamptz NOT NULL DEFAULT now(),
    completed_at   timestamptz,
    expires_at     timestamptz NOT NULL,
    PRIMARY KEY (endpoint, key),
    CONSTRAINT idempotency_terminal_has_result CHECK (
        status = 'in_progress'
        OR (response_code IS NOT NULL AND completed_at IS NOT NULL)
    )
);

CREATE INDEX idempotency_keys_expires_at_idx ON idempotency_keys (expires_at);

-- +goose Down
DROP TABLE IF EXISTS idempotency_keys;
