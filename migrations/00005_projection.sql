-- +goose Up
-- Проекция строится консьюмером из событий и может быть перестроена заново,
-- поэтому без FK на accounts: отставание проекции не должно ломать запись.
CREATE TABLE account_turnover (
    account_id   uuid        NOT NULL,
    currency     char(3)     NOT NULL,
    day          date        NOT NULL,
    debit_units  bigint      NOT NULL DEFAULT 0,
    credit_units bigint      NOT NULL DEFAULT 0,
    entries      int         NOT NULL DEFAULT 0,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id, currency, day),
    CONSTRAINT account_turnover_non_negative
        CHECK (debit_units >= 0 AND credit_units >= 0 AND entries >= 0)
);

CREATE INDEX account_turnover_day_idx ON account_turnover (day DESC);

-- +goose Down
DROP TABLE IF EXISTS account_turnover;
