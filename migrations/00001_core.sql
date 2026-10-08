-- +goose Up
CREATE TYPE entry_direction AS ENUM ('debit', 'credit');
CREATE TYPE account_kind AS ENUM ('asset', 'liability', 'equity', 'revenue', 'expense');

-- debit = +, credit = -
CREATE TABLE currencies (
    code     char(3) PRIMARY KEY,
    exponent smallint NOT NULL CHECK (exponent BETWEEN 0 AND 4)
);

INSERT INTO currencies (code, exponent) VALUES
    ('RUB', 2), ('USD', 2), ('EUR', 2), ('JPY', 0);

CREATE TABLE accounts (
    id             uuid         PRIMARY KEY,
    owner_id       uuid         NOT NULL,
    kind           account_kind NOT NULL,
    allow_negative boolean      NOT NULL DEFAULT false,
    created_at     timestamptz  NOT NULL DEFAULT now(),
    closed_at      timestamptz,
    UNIQUE (id, allow_negative)
);

CREATE INDEX accounts_owner_idx ON accounts (owner_id);

CREATE TABLE account_balances (
    account_id     uuid        NOT NULL,
    currency       char(3)     NOT NULL REFERENCES currencies (code),
    balance        bigint      NOT NULL DEFAULT 0,
    version        bigint      NOT NULL DEFAULT 0,
    allow_negative boolean     NOT NULL,
    updated_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id, currency),
    FOREIGN KEY (account_id, allow_negative)
        REFERENCES accounts (id, allow_negative) ON UPDATE CASCADE,
    CONSTRAINT account_balances_no_overdraft
        CHECK (allow_negative OR balance >= 0)
);

CREATE TABLE transactions (
    id         uuid        PRIMARY KEY,
    kind       text        NOT NULL,
    reference  text,
    metadata   jsonb       NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX transactions_created_at_idx ON transactions (created_at DESC);

CREATE TABLE entries (
    id             bigint          GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id uuid            NOT NULL REFERENCES transactions (id),
    seq            smallint        NOT NULL,
    account_id     uuid            NOT NULL,
    currency       char(3)         NOT NULL,
    direction      entry_direction NOT NULL,
    amount         bigint          NOT NULL CHECK (amount > 0),
    signed_amount  bigint          GENERATED ALWAYS AS (
                       CASE WHEN direction = 'debit'::entry_direction
                            THEN amount ELSE -amount END
                   ) STORED,
    created_at     timestamptz     NOT NULL DEFAULT now(),
    UNIQUE (transaction_id, seq),
    FOREIGN KEY (account_id, currency)
        REFERENCES account_balances (account_id, currency)
);

CREATE INDEX entries_account_idx ON entries (account_id, currency, id DESC);

-- +goose Down
DROP TABLE IF EXISTS entries;
DROP TABLE IF EXISTS transactions;
DROP TABLE IF EXISTS account_balances;
DROP TABLE IF EXISTS accounts;
DROP TABLE IF EXISTS currencies;
DROP TYPE IF EXISTS account_kind;
DROP TYPE IF EXISTS entry_direction;
