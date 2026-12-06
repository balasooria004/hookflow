// k6 load test: event ingestion through the public API.
//
// Each run creates its own endpoints (pointing at the fake receiver) that
// subscribe to a unique event type, so concurrent or earlier runs do not
// interfere, then sends EVENTS events from VUS virtual users.
//
// Driven by scripts/loadtest.sh; environment:
//   API, OWNER_TOKEN, SCENARIO, RUN_ID, EVENTS, VUS, ENDPOINTS, RECEIVER, PAYLOAD_BYTES
import http from 'k6/http';
import { check } from 'k6';
import exec from 'k6/execution';

const API = __ENV.API || 'http://api:8080/api/v1';
const OWNER_TOKEN = __ENV.OWNER_TOKEN;
const SCENARIO = __ENV.SCENARIO || 'baseline';
const RUN = (__ENV.RUN_ID || `${Date.now()}`).toLowerCase().replace(/[^a-z0-9]/g, '');
const EVENTS = parseInt(__ENV.EVENTS || '1000', 10);
const VUS = parseInt(__ENV.VUS || '20', 10);
const ENDPOINTS = parseInt(__ENV.ENDPOINTS || '1', 10);
const RECEIVER = __ENV.RECEIVER || 'http://receiver:9999/ok';
const PAYLOAD_BYTES = parseInt(__ENV.PAYLOAD_BYTES || '0', 10);
const EVENT_TYPE = `load.r${RUN}`;

export const options = {
  scenarios: {
    ingest: { executor: 'shared-iterations', vus: VUS, iterations: EVENTS, maxDuration: '20m' },
  },
  // Declaring a threshold on the tagged sub-metric makes k6 report ingestion
  // latency separately from the setup() requests.
  thresholds: {
    'http_req_duration{scenario:ingest}': ['p(99)<60000'],
    'http_req_failed{scenario:ingest}': ['rate<1'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

function auth(token) {
  return { headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${token}` } };
}

export function setup() {
  for (let i = 0; i < ENDPOINTS; i++) {
    const r = http.post(`${API}/endpoints`, JSON.stringify({
      name: `load-${SCENARIO}-${RUN}-${i}`,
      url: RECEIVER,
      subscribed_events: [EVENT_TYPE],
      max_concurrency: 1000,
    }), auth(OWNER_TOKEN));
    if (r.status !== 201) throw new Error(`create endpoint: ${r.status} ${r.body}`);
  }
  const k = http.post(`${API}/api-keys`, JSON.stringify({ name: `load-${RUN}`, scopes: ['events:write'] }), auth(OWNER_TOKEN));
  if (k.status !== 201) throw new Error(`create api key: ${k.status} ${k.body}`);
  return { key: k.json('key'), pad: 'x'.repeat(PAYLOAD_BYTES) };
}

export default function (data) {
  const n = exec.scenario.iterationInTest;
  const body = JSON.stringify({
    event_type: EVENT_TYPE,
    source: 'k6',
    idempotency_key: `${RUN}-${n}`,
    data: { n, order_id: `ORD-${n}`, amount: 150, currency: 'USD', pad: data.pad },
  });
  const r = http.post(`${API}/events`, body, auth(data.key));
  check(r, { 'accepted (202)': (res) => res.status === 202 });
}

export function handleSummary(data) {
  const m = data.metrics;
  const dur = m['http_req_duration{scenario:ingest}'].values;
  const out = {
    scenario: SCENARIO,
    run_id: RUN,
    events: EVENTS,
    vus: VUS,
    endpoints: ENDPOINTS,
    payload_bytes: PAYLOAD_BYTES,
    duration_s: data.state.testRunDurationMs / 1000,
    ingest_requests: m.iterations.values.count,
    ingest_rate_per_s: m.iterations.values.rate,
    accepted_ratio: m.checks.values.rate,
    failed_ratio: m['http_req_failed{scenario:ingest}'].values.rate,
    latency_ms: { avg: dur.avg, p50: dur.med, p90: dur['p(90)'], p95: dur['p(95)'], p99: dur['p(99)'], max: dur.max },
  };
  return {
    [`/results/${SCENARIO}-${RUN}.k6.json`]: JSON.stringify(out, null, 2),
    stdout: JSON.stringify(out) + '\n',
  };
}
