#!/usr/bin/env bash
set -uo pipefail

COMPOSE="docker compose -f deploy/docker-compose.yml"
psql() { $COMPOSE exec -T postgres psql -U ledger -d ledger -v ON_ERROR_STOP=1 -q -t -A "$@"; }

A=aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa
B=bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb
F=ffffffff-ffff-4fff-8fff-ffffffffffff

fails=0

ok() {
  if printf '%s' "$2" | psql >/dev/null 2>&1; then
    echo "ok    $1"
  else
    echo "FAIL  $1 (expected success)"; fails=$((fails + 1))
  fi
}

rejects() {
  local out
  out=$(printf '%s' "$2" | psql 2>&1)
  if [ $? -ne 0 ]; then
    echo "ok    $1 -> $(printf '%s' "$out" | grep -m1 -oE 'ERROR:.*' | cut -c1-80)"
  else
    echo "FAIL  $1 (expected rejection)"; fails=$((fails + 1))
  fi
}

eq() {
  local got
  got=$(printf '%s' "$3" | psql | tr -d '[:space:]')
  if [ "$got" = "$2" ]; then
    echo "ok    $1 = $2"
  else
    echo "FAIL  $1: want $2, got '$got'"; fails=$((fails + 1))
  fi
}

printf '%s' "TRUNCATE entries, transactions, account_balances, accounts, idempotency_keys;" | psql >/dev/null

ok "setup" "
INSERT INTO accounts (id, owner_id, kind, allow_negative) VALUES
  ('$A', gen_random_uuid(), 'asset',  false),
  ('$B', gen_random_uuid(), 'asset',  false),
  ('$F', gen_random_uuid(), 'equity', true);
INSERT INTO account_balances (account_id, currency, allow_negative) VALUES
  ('$A','RUB',false), ('$B','RUB',false), ('$F','RUB',true), ('$A','USD',false);
"

rejects "single-sided entry" "
BEGIN;
INSERT INTO transactions (id, kind) VALUES ('10000000-0000-4000-8000-000000000001','deposit');
INSERT INTO entries (transaction_id, seq, account_id, currency, direction, amount)
  VALUES ('10000000-0000-4000-8000-000000000001', 1, '$A', 'RUB', 'debit', 1000);
COMMIT;
"

rejects "debit 1000 vs credit 999" "
BEGIN;
INSERT INTO transactions (id, kind) VALUES ('10000000-0000-4000-8000-000000000002','deposit');
INSERT INTO entries (transaction_id, seq, account_id, currency, direction, amount) VALUES
  ('10000000-0000-4000-8000-000000000002', 1, '$A', 'RUB', 'debit',  1000),
  ('10000000-0000-4000-8000-000000000002', 2, '$F', 'RUB', 'credit',  999);
COMMIT;
"

rejects "cross-currency transaction" "
BEGIN;
INSERT INTO transactions (id, kind) VALUES ('10000000-0000-4000-8000-000000000003','transfer');
INSERT INTO entries (transaction_id, seq, account_id, currency, direction, amount) VALUES
  ('10000000-0000-4000-8000-000000000003', 1, '$A', 'RUB', 'debit',  100),
  ('10000000-0000-4000-8000-000000000003', 2, '$A', 'USD', 'credit', 100);
COMMIT;
"

rejects "negative amount" "
INSERT INTO entries (transaction_id, seq, account_id, currency, direction, amount)
  VALUES ('10000000-0000-4000-8000-000000000009', 1, '$A', 'RUB', 'debit', -5);
"

rejects "unopened (account, currency)" "
BEGIN;
INSERT INTO transactions (id, kind) VALUES ('10000000-0000-4000-8000-000000000004','transfer');
INSERT INTO entries (transaction_id, seq, account_id, currency, direction, amount) VALUES
  ('10000000-0000-4000-8000-000000000004', 1, '$B', 'EUR', 'debit',  100),
  ('10000000-0000-4000-8000-000000000004', 2, '$F', 'EUR', 'credit', 100);
COMMIT;
"

ok "deposit 1000 to A" "
BEGIN;
INSERT INTO transactions (id, kind) VALUES ('20000000-0000-4000-8000-000000000001','deposit');
INSERT INTO entries (transaction_id, seq, account_id, currency, direction, amount) VALUES
  ('20000000-0000-4000-8000-000000000001', 1, '$A', 'RUB', 'debit',  1000),
  ('20000000-0000-4000-8000-000000000001', 2, '$F', 'RUB', 'credit', 1000);
UPDATE account_balances SET balance = balance + 1000, version = version + 1
  WHERE account_id = '$A' AND currency = 'RUB';
UPDATE account_balances SET balance = balance - 1000, version = version + 1
  WHERE account_id = '$F' AND currency = 'RUB';
COMMIT;
"

ok "transfer 300 A -> B" "
BEGIN;
INSERT INTO transactions (id, kind) VALUES ('20000000-0000-4000-8000-000000000002','transfer');
INSERT INTO entries (transaction_id, seq, account_id, currency, direction, amount) VALUES
  ('20000000-0000-4000-8000-000000000002', 1, '$B', 'RUB', 'debit',  300),
  ('20000000-0000-4000-8000-000000000002', 2, '$A', 'RUB', 'credit', 300);
UPDATE account_balances SET balance = balance - 300, version = version + 1
  WHERE account_id = '$A' AND currency = 'RUB';
UPDATE account_balances SET balance = balance + 300, version = version + 1
  WHERE account_id = '$B' AND currency = 'RUB';
COMMIT;
"

rejects "overdraft on A" "
BEGIN;
INSERT INTO transactions (id, kind) VALUES ('30000000-0000-4000-8000-000000000001','transfer');
INSERT INTO entries (transaction_id, seq, account_id, currency, direction, amount) VALUES
  ('30000000-0000-4000-8000-000000000001', 1, '$B', 'RUB', 'debit',  10000),
  ('30000000-0000-4000-8000-000000000001', 2, '$A', 'RUB', 'credit', 10000);
UPDATE account_balances SET balance = balance - 10000 WHERE account_id = '$A' AND currency = 'RUB';
UPDATE account_balances SET balance = balance + 10000 WHERE account_id = '$B' AND currency = 'RUB';
COMMIT;
"

rejects "forged allow_negative" "
UPDATE account_balances SET allow_negative = true WHERE account_id = '$A' AND currency = 'RUB';
"

rejects "update entries"      "UPDATE entries SET amount = 1 WHERE amount = 300;"
rejects "delete entries"      "DELETE FROM entries WHERE amount = 300;"
rejects "delete transactions" "DELETE FROM transactions;"

eq "balance A"        "700"   "SELECT balance FROM account_balances WHERE account_id='$A' AND currency='RUB';"
eq "balance B"        "300"   "SELECT balance FROM account_balances WHERE account_id='$B' AND currency='RUB';"
eq "balance F"        "-1000" "SELECT balance FROM account_balances WHERE account_id='$F' AND currency='RUB';"
eq "balance drift"    "0"     "SELECT count(*) FROM balance_drift;"
eq "ledger imbalance" "0"     "SELECT count(*) FROM ledger_imbalance;"
eq "sum of balances"  "0"     "SELECT coalesce(sum(balance),0) FROM account_balances;"

echo
if [ "$fails" -eq 0 ]; then
  echo "all passed"
else
  echo "$fails failed"
  exit 1
fi
