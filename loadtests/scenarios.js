// k6 load tests against the seeded dataset. Run through Docker (see README):
//   docker compose --profile loadtest run --rm k6 run -e SCENARIO=mixed /loadtests/scenarios.js
//
// SCENARIO   write | read | mixed            (default mixed)
// DURATION   e.g. 60s                         (default 60s)
// WRITE_VUS  concurrent writers, write test   (default 32)
// WRITE_RATE batches per second, mixed test   (default 50, i.e. 25k events/s at BATCH=500)
// READ_VUS   concurrent readers               (default 100)
// BATCH      events per POST                  (default 500)
// UUID       7 | 4, event_id version to send  (default 7)

import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';
import { SharedArray } from 'k6/data';

const BASE = __ENV.BASE_URL || 'http://app:8000';
const SCENARIO = __ENV.SCENARIO || 'mixed';
const DURATION = __ENV.DURATION || '60s';
const BATCH = parseInt(__ENV.BATCH || '500');
const UUID = __ENV.UUID || '7';
const METRICS = ['api_calls', 'compute_ms', 'egress_bytes', 'storage_gb_hours', 'seats'];

// Seeded tenants, ordered by size (rank 0 = largest).
const tenants = new SharedArray('tenants', () =>
  open('/keys/api_keys.csv')
    .trim()
    .split('\n')
    .slice(1)
    .map((line) => {
      const [tenantId, rank, key] = line.trim().split(',');
      return { id: Number(tenantId), rank: Number(rank), key };
    })
    .sort((a, b) => a.rank - b.rank),
);

const eventsAccepted = new Counter('events_accepted');

// Same skew as the seed: big tenants are hit far more often, like real traffic.
function pickTenant() {
  return tenants[Math.floor(tenants.length * Math.random() ** 5)];
}

function hex(n) {
  let s = '';
  for (let i = 0; i < n; i++) s += Math.floor(Math.random() * 16).toString(16);
  return s;
}

function uuid(ms) {
  const variant = (8 + Math.floor(Math.random() * 4)).toString(16);
  if (UUID === '4') return `${hex(8)}-${hex(4)}-4${hex(3)}-${variant}${hex(3)}-${hex(12)}`;
  const t = ms.toString(16).padStart(12, '0');
  return `${t.slice(0, 8)}-${t.slice(8, 12)}-7${hex(3)}-${variant}${hex(3)}-${hex(12)}`;
}

function iso(ms) {
  return new Date(ms).toISOString();
}

function scenarios() {
  const writer = { exec: 'write', vus: parseInt(__ENV.WRITE_VUS || '32'), duration: DURATION };
  const reader = { exec: 'read', vus: parseInt(__ENV.READ_VUS || '100'), duration: DURATION };
  if (SCENARIO === 'write') return { write: { executor: 'constant-vus', ...writer } };
  if (SCENARIO === 'read') return { read: { executor: 'constant-vus', ...reader } };
  return {
    // Writes arrive at a fixed rate (open model), so read latency is measured
    // under a known, steady write load rather than whatever the writers manage.
    write: {
      executor: 'constant-arrival-rate',
      exec: 'write',
      rate: parseInt(__ENV.WRITE_RATE || '50'),
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 64,
      maxVUs: 256,
    },
    read: { executor: 'constant-vus', ...reader },
  };
}

export const options = {
  scenarios: scenarios(),
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
  thresholds: {
    http_req_failed: ['rate<0.01'],
    'http_req_duration{name:GET /v1/usage}': ['p(95)<50'],
    'http_req_duration{name:GET /v1/events}': ['p(95)<50'],
    'http_req_duration{name:POST /v1/events}': ['p(95)<500'],
  },
};

export function write() {
  const tenant = pickTenant();
  const now = Date.now();
  const events = [];
  for (let i = 0; i < BATCH; i++) {
    const ts = now - Math.floor(Math.random() * 300_000); // last 5 minutes
    events.push({
      event_id: uuid(ts),
      metric: METRICS[Math.floor(METRICS.length * Math.random() ** 2)],
      quantity: 1 + Math.floor(Math.random() * 100),
      timestamp: iso(ts),
    });
  }
  const res = http.post(`${BASE}/v1/events`, JSON.stringify({ events }), {
    headers: { 'Content-Type': 'application/json', 'X-API-Key': tenant.key },
    tags: { name: 'POST /v1/events' },
  });
  if (check(res, { 'ingest 202': (r) => r.status === 202 })) {
    eventsAccepted.add(res.json('accepted'));
  }
}

const DAY = 86_400_000;

export function read() {
  const tenant = pickTenant();
  const headers = { headers: { 'X-API-Key': tenant.key } };
  const now = Date.now();
  const r = Math.random();
  let res;
  if (r < 0.85) {
    // Dashboard-style usage queries.
    let q;
    if (r < 0.45) q = `granularity=day&from=${iso(now - 30 * DAY)}&to=${iso(now)}`;
    else if (r < 0.65) q = `granularity=hour&from=${iso(now - 7 * DAY)}&to=${iso(now)}`;
    else if (r < 0.75) q = `granularity=month&from=${iso(now - 180 * DAY)}&to=${iso(now)}`;
    else q = `granularity=day&metric=api_calls&from=${iso(now - 30 * DAY)}&to=${iso(now)}`;
    res = http.get(`${BASE}/v1/usage?${q}`, { ...headers, tags: { name: 'GET /v1/usage' } });
    check(res, { 'usage 200': (x) => x.status === 200 });
  } else {
    // Audit-style raw event page somewhere in the last 30 days.
    const start = now - Math.floor(Math.random() * 30) * DAY;
    res = http.get(`${BASE}/v1/events?limit=100&from=${iso(start - DAY)}&to=${iso(start)}`, {
      ...headers,
      tags: { name: 'GET /v1/events' },
    });
    check(res, { 'events 200': (x) => x.status === 200 });
  }
}
