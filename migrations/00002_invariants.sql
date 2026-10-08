-- +goose Up
-- +goose StatementBegin
CREATE FUNCTION assert_transaction_balanced() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    entry_count int;
    bad         record;
BEGIN
    SELECT count(*) INTO entry_count
    FROM entries WHERE transaction_id = NEW.transaction_id;

    IF entry_count < 2 THEN
        RAISE EXCEPTION 'transaction % has % entry(ies), need at least 2',
            NEW.transaction_id, entry_count
            USING ERRCODE = 'check_violation';
    END IF;

    FOR bad IN
        SELECT currency, sum(signed_amount) AS delta
        FROM entries
        WHERE transaction_id = NEW.transaction_id
        GROUP BY currency
        HAVING sum(signed_amount) <> 0
    LOOP
        RAISE EXCEPTION 'transaction % unbalanced in %: %',
            NEW.transaction_id, bad.currency, bad.delta
            USING ERRCODE = 'check_violation';
    END LOOP;

    RETURN NULL;
END;
$$;
-- +goose StatementEnd

CREATE CONSTRAINT TRIGGER entries_balanced
    AFTER INSERT ON entries
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION assert_transaction_balanced();

-- +goose StatementBegin
CREATE FUNCTION forbid_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only', TG_TABLE_NAME
        USING ERRCODE = 'restrict_violation';
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER entries_append_only
    BEFORE UPDATE OR DELETE ON entries
    FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();

CREATE TRIGGER transactions_append_only
    BEFORE UPDATE OR DELETE ON transactions
    FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();

CREATE VIEW computed_balances AS
    SELECT account_id, currency, sum(signed_amount) AS balance
    FROM entries
    GROUP BY account_id, currency;

CREATE VIEW balance_drift AS
    SELECT b.account_id,
           b.currency,
           b.balance                          AS stored,
           coalesce(c.balance, 0)             AS computed,
           b.balance - coalesce(c.balance, 0) AS drift
    FROM account_balances b
    LEFT JOIN computed_balances c
           ON c.account_id = b.account_id AND c.currency = b.currency
    WHERE b.balance <> coalesce(c.balance, 0);

CREATE VIEW ledger_imbalance AS
    SELECT currency, sum(signed_amount) AS total
    FROM entries
    GROUP BY currency
    HAVING sum(signed_amount) <> 0;

-- +goose Down
DROP VIEW IF EXISTS ledger_imbalance;
DROP VIEW IF EXISTS balance_drift;
DROP VIEW IF EXISTS computed_balances;
DROP TRIGGER IF EXISTS transactions_append_only ON transactions;
DROP TRIGGER IF EXISTS entries_append_only ON entries;
DROP TRIGGER IF EXISTS entries_balanced ON entries;
DROP FUNCTION IF EXISTS forbid_mutation();
DROP FUNCTION IF EXISTS assert_transaction_balanced();
