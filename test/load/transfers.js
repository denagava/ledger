import http from 'k6/http';
import { Counter, Trend } from 'k6/metrics';

const BASE = __ENV.BASE_URL || 'http://ledgerd:8080';
const ACCOUNTS = Number(__ENV.ACCOUNTS || 1000);
const PROFILE = __ENV.PROFILE || 'uniform';
const STRATEGY = __ENV.STRATEGY || 'locking';
const VUS = Number(__ENV.VUS || 32);
const DURATION_S = Number(__ENV.DURATION_S || 30);
const RUN = __ENV.RUN || `${STRATEGY}-${PROFILE}`;

const FUNDING = 'ffffffff-ffff-4fff-8fff-ffffffffffff';
const POOR = 10;
const RICH_UNITS = 1000000000;
const POOR_UNITS = 1000;
const OPPOSING_PAIRS = 10;
const DUPLICATE_SHARE = 0.05;
const POOR_SHARE = 0.02;

const ok = new Counter('transfers_ok');
const replayed = new Counter('transfers_replayed');
const insufficient = new Counter('transfers_insufficient');
const conflict = new Counter('transfers_conflict');
const unexpected = new Counter('transfers_unexpected');
const duplicateMismatch = new Counter('transfers_duplicate_mismatch');
const latency = new Trend('transfer_ms', true);

export const options = {
  setupTimeout: '10m',
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    transfers: {
      executor: 'constant-vus',
      vus: VUS,
      duration: `${DURATION_S}s`,
      gracefulStop: '30s',
    },
  },
  thresholds: {
    transfers_unexpected: ['count==0'],
    transfers_duplicate_mismatch: ['count==0'],
  },
};

const accountId = (i) => `00000000-0000-4000-8000-${String(i).padStart(12, '0')}`;
const randomInt = (n) => Math.floor(Math.random() * n);
const ordinary = ACCOUNTS - POOR;

function request(from, to, units, key) {
  return [
    'POST',
    `${BASE}/v1/transfers`,
    JSON.stringify({
      from_account_id: from,
      to_account_id: to,
      amount: { units: String(units), currency: 'RUB' },
      reference: key,
    }),
    { headers: { 'Content-Type': 'application/json', 'Idempotency-Key': key } },
  ];
}

function differentFrom(index) {
  const other = randomInt(ordinary - 1);
  return other >= index ? other + 1 : other;
}

function pick() {
  if (Math.random() < POOR_SHARE) {
    return [ordinary + randomInt(POOR), randomInt(ordinary), 100 + randomInt(900)];
  }

  const amount = 1 + randomInt(1000);
  if (PROFILE === 'opposing' && Math.random() < 0.2) {
    const left = 2 * randomInt(OPPOSING_PAIRS);
    return Math.random() < 0.5 ? [left, left + 1, amount] : [left + 1, left, amount];
  }
  if (PROFILE === 'hot' && Math.random() < 0.5) {
    const other = 1 + randomInt(ordinary - 1);
    return Math.random() < 0.5 ? [0, other, amount] : [other, 0, amount];
  }

  const from = randomInt(ordinary);
  return [from, differentFrom(from), amount];
}

function reason(res) {
  try {
    const details = res.json('details') || [];
    const info = details.find((d) => d['@type'] === 'type.googleapis.com/google.rpc.ErrorInfo');
    return info ? info.reason : '';
  } catch (e) {
    return '';
  }
}

function classify(res) {
  if (res.status === 200) {
    const body = res.json();
    if (body.replayed) {
      replayed.add(1);
    } else {
      ok.add(1);
      latency.add(res.timings.duration);
    }
    return body;
  }
  if (reason(res) === 'INSUFFICIENT_FUNDS') {
    insufficient.add(1);
  } else if (res.status === 409) {
    conflict.add(1);
  } else {
    unexpected.add(1);
    console.error(`unexpected ${res.status}: ${res.body}`);
  }
  return null;
}

function checkDuplicates(first, second) {
  if (!first || !second) {
    return;
  }
  const sameTransaction = first.transaction.transaction_id === second.transaction.transaction_id;
  if (!sameTransaction || first.replayed === second.replayed) {
    duplicateMismatch.add(1);
    console.error(`duplicate mismatch: ${JSON.stringify([first, second])}`);
  }
}

export function setup() {
  for (let i = 0; i < ACCOUNTS; i++) {
    const units = i >= ordinary ? POOR_UNITS : RICH_UNITS;
    const req = request(FUNDING, accountId(i), units, `fund-${i}`);
    const res = http.post(req[1], req[2], req[3]);
    if (res.status !== 200) {
      throw new Error(`funding account ${i}: ${res.status} ${res.body}`);
    }
  }
}

export default function () {
  const [from, to, units] = pick();
  const key = `load-${__VU}-${__ITER}`;
  const req = request(accountId(from), accountId(to), units, key);

  if (Math.random() < DUPLICATE_SHARE) {
    const [first, second] = http.batch([req, req]);
    checkDuplicates(classify(first), classify(second));
    return;
  }
  classify(http.post(req[1], req[2], req[3]));
}

export function handleSummary(data) {
  const count = (name) => (data.metrics[name] ? data.metrics[name].values.count : 0);
  const trend = (name, stat) => (data.metrics[name] ? data.metrics[name].values[stat] : 0);
  const line = (key, value) => `${key}=${value}\n`;

  const report = [
    line('STRATEGY', STRATEGY),
    line('PROFILE', PROFILE),
    line('FUNDED', ACCOUNTS),
    line('TPS', (count('transfers_ok') / DURATION_S).toFixed(0)),
    line('P50', trend('transfer_ms', 'med').toFixed(1)),
    line('P95', trend('transfer_ms', 'p(95)').toFixed(1)),
    line('P99', trend('transfer_ms', 'p(99)').toFixed(1)),
    line('MAX', trend('transfer_ms', 'max').toFixed(1)),
    line('OK', count('transfers_ok')),
    line('REPLAYED', count('transfers_replayed')),
    line('INSUFFICIENT', count('transfers_insufficient')),
    line('CONFLICT', count('transfers_conflict')),
    line('UNEXPECTED', count('transfers_unexpected')),
    line('DUPLICATE_MISMATCH', count('transfers_duplicate_mismatch')),
  ].join('');

  return { [`/results/${RUN}.env`]: report, stdout: report };
}
