INSERT INTO accounts (id, owner_id, kind, allow_negative)
VALUES ('ffffffff-ffff-4fff-8fff-ffffffffffff', 'ffffffff-ffff-4fff-8fff-ffffffffffff', 'equity', true);

INSERT INTO account_balances (account_id, currency, allow_negative)
VALUES ('ffffffff-ffff-4fff-8fff-ffffffffffff', 'RUB', true);

INSERT INTO accounts (id, owner_id, kind, allow_negative)
SELECT id, id, 'asset', false
FROM (
    SELECT ('00000000-0000-4000-8000-' || lpad(i::text, 12, '0'))::uuid AS id
    FROM generate_series(0, :accounts - 1) AS i
) AS seeded;

INSERT INTO account_balances (account_id, currency, allow_negative)
SELECT ('00000000-0000-4000-8000-' || lpad(i::text, 12, '0'))::uuid, 'RUB', false
FROM generate_series(0, :accounts - 1) AS i;
