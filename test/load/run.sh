#!/usr/bin/env bash
set -uo pipefail
export MSYS_NO_PATHCONV=1

cd "$(dirname "$0")/../.."

STRATEGIES=${STRATEGIES:-locking serializable optimistic}
PROFILES=${PROFILES:-uniform opposing hot}
ACCOUNTS=${ACCOUNTS:-1000}
VUS=${VUS:-32}
DURATION_S=${DURATION_S:-30}
SETTLE_S=${SETTLE_S:-900}
WARMUP=${WARMUP:-1}
STOP_ON_FAIL=${STOP_ON_FAIL:-0}
GOOSE_VERSION=${GOOSE_VERSION:-v3.22.1}
DSN=${DSN:-postgres://ledger:ledger@127.0.0.1:5433/ledger?sslmode=disable}

export LEDGER_LOG_LEVEL=warn
COMPOSE="docker compose -p ledger-load -f deploy/docker-compose.yml --profile app --profile load"
RESULTS=test/load/results
mkdir -p "$RESULTS"

psql() { $COMPOSE exec -T postgres psql -U ledger -d ledger -v ON_ERROR_STOP=1 -q -t -A "$@"; }
scalar() { printf '%s' "$1" | psql | tr -d '[:space:]'; }
metric() { $COMPOSE exec -T ledgerd wget -qO- http://127.0.0.1:9100/metrics | awk -v m="$1" '$1 == m { printf "%d", $2 }'; }

fails=0
eq() {
  local got
  got=$(scalar "$3")
  if [ "$got" = "$2" ]; then
    echo "ok    $1 = $2"
  else
    echo "FAIL  $1: want $2, got '$got'"
    fails=$((fails + 1))
  fi
}

PROJECTION_DIFF="
WITH e AS (
    SELECT account_id, currency,
           coalesce(sum(amount) FILTER (WHERE direction = 'debit'), 0)::bigint AS d,
           coalesce(sum(amount) FILTER (WHERE direction = 'credit'), 0)::bigint AS c,
           count(*)::bigint AS n
    FROM entries GROUP BY 1, 2
), t AS (
    SELECT account_id, currency,
           sum(debit_units)::bigint AS d, sum(credit_units)::bigint AS c, sum(entries)::bigint AS n
    FROM account_turnover GROUP BY 1, 2
)
SELECT count(*) FROM e FULL JOIN t USING (account_id, currency)
WHERE (e.d, e.c, e.n) IS DISTINCT FROM (t.d, t.c, t.n);"

settle() {
  local pending diff started=$SECONDS
  while [ $((SECONDS - started)) -lt "$SETTLE_S" ]; do
    pending=$(scalar "SELECT count(*) FROM outbox WHERE published_at IS NULL;")
    diff=$(scalar "$PROJECTION_DIFF")
    settled_s=$((SECONDS - started))
    if [ "$pending" = "0" ] && [ "$diff" = "0" ]; then
      return 0
    fi
    sleep 1
  done
  echo "did not settle in ${SETTLE_S}s: outbox pending=$pending, projection diff=$diff"
  return 1
}

check() {
  local expected=$((FUNDED + OK))
  eq "ledger_imbalance rows" 0 "SELECT count(*) FROM ledger_imbalance;"
  eq "balance_drift rows" 0 "SELECT count(*) FROM balance_drift;"
  eq "sum of balances" 0 "SELECT coalesce(sum(balance), 0) FROM account_balances;"
  eq "overdrafts" 0 "SELECT count(*) FROM account_balances WHERE NOT allow_negative AND balance < 0;"
  eq "transactions vs acknowledged" "$expected" "SELECT count(*) FROM transactions;"
  eq "transactions without a key" 0 "SELECT count(*) FROM transactions t WHERE NOT EXISTS (SELECT 1 FROM idempotency_keys k WHERE k.transaction_id = t.id);"
  eq "transactions shared by keys" 0 "SELECT count(*) FROM (SELECT transaction_id FROM idempotency_keys WHERE transaction_id IS NOT NULL GROUP BY 1 HAVING count(*) > 1) s;"
  eq "keys in progress" 0 "SELECT count(*) FROM idempotency_keys WHERE status = 'in_progress';"
  eq "unpublished events" 0 "SELECT count(*) FROM outbox WHERE published_at IS NULL;"
  eq "events vs transactions" "$expected" "SELECT count(*) FROM outbox;"
  eq "processed vs transactions" "$expected" "SELECT count(*) FROM processed_events;"
  eq "projection diff" 0 "$PROJECTION_DIFF"
}

summary="$RESULTS/summary.md"
{
  echo "| Стратегия | Профиль | TPS | p50, мс | p95, мс | p99, мс | Успешно | Недостаток средств | 409 | Конфликтов | Ретраев | Сдались | Догон, с | Инварианты |"
  echo "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"
} > "$summary"

prepare() {
  $COMPOSE down -v --remove-orphans >/dev/null 2>&1
  $COMPOSE up -d --wait postgres redpanda || exit 1
  go run "github.com/pressly/goose/v3/cmd/goose@$GOOSE_VERSION" -dir migrations postgres "$DSN" up >/dev/null || { echo "migrate failed"; exit 1; }
  psql -v accounts="$ACCOUNTS" < test/load/seed.sql || exit 1
  LEDGER_STRATEGY=$1 $COMPOSE up -d --wait ledgerd projector || exit 1
}

drive() {
  $COMPOSE run --rm -e STRATEGY="$1" -e PROFILE="$2" -e ACCOUNTS="$ACCOUNTS"     -e VUS="$VUS" -e DURATION_S="$DURATION_S" -e RUN="$3"     k6 run --quiet /scripts/transfers.js
}

$COMPOSE build ledgerd projector || exit 1

# the first run after a build is about twice as slow whatever its profile
if [ "$WARMUP" = "1" ]; then
  echo "=== warmup, discarded"
  prepare locking
  drive locking uniform warmup >/dev/null
  rm -f "$RESULTS/warmup.env"
fi

for strategy in $STRATEGIES; do
  for profile in $PROFILES; do
    run="$strategy-$profile"
    echo "=== $run"
    before=$fails

    prepare "$strategy"
    drive "$strategy" "$profile" "$run"
    k6_exit=$?

    if [ ! -s "$RESULTS/$run.env" ]; then
      echo "no k6 report for $run"
      exit 1
    fi
    # shellcheck disable=SC1090
    . "$RESULTS/$run.env"

    [ "$k6_exit" -eq 0 ] || { echo "FAIL  k6 exited with $k6_exit"; fails=$((fails + 1)); }
    settle || fails=$((fails + 1))
    check

    conflicted=$(metric ledger_conflicted_operations_total)
    retries=$(metric ledger_conflict_retries_total)
    exhausted=$(metric ledger_conflict_exhausted_total)

    verdict="ok"
    [ "$fails" -eq "$before" ] || verdict="FAIL"
    echo "| $strategy | $profile | $TPS | $P50 | $P95 | $P99 | $OK | $INSUFFICIENT | $CONFLICT | $conflicted | $retries | $exhausted | $settled_s | $verdict |" >> "$summary"

    if [ "$verdict" = "FAIL" ]; then
      $COMPOSE logs --no-color ledgerd projector > "$RESULTS/$run.log" 2>&1
      if [ "$STOP_ON_FAIL" = "1" ]; then
        echo "stopped on $run, the stack is left running"
        exit 1
      fi
    fi
  done
done

$COMPOSE down -v --remove-orphans >/dev/null 2>&1

cat "$summary"
if [ "$fails" -eq 0 ]; then
  echo "all passed"
else
  echo "$fails check(s) failed"
  exit 1
fi
