// k6 load test: a constant arrival rate of POST /v1/notifications, every one
// to the fake receiver in mode=ok. Run it through compose (see loadtest/README.md):
//
//   docker compose --profile loadtest run --rm -e RUN_ID=r1 -e RATE=200 -e DURATION=2m k6 run /loadtest/script.js
//
// k6 measures the API side. End-to-end delivery latency is computed afterwards
// from Postgres with loadtest/report.sql, filtered by RUN_ID.
import http from 'k6/http';
import { check } from 'k6';

const API = __ENV.API || 'http://api:8080';
const API_KEY = __ENV.API_KEY || 'dev-api-key';
const RUN_ID = __ENV.RUN_ID || 'r1';

export const options = {
  scenarios: {
    constant_rate: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE || 200),
      timeUnit: '1s',
      duration: __ENV.DURATION || '2m',
      // Enough VUs that k6 itself is not the limit: with ~1 s responses, a
      // rate of R needs about R VUs (Little's law).
      preAllocatedVUs: 100,
      maxVUs: Number(__ENV.MAX_VUS || 2000),
    },
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const key = `${RUN_ID}-${__VU}-${__ITER}`;
  const body = JSON.stringify({
    channel: 'webhook',
    recipient: 'http://fakereceiver:8090/hook?mode=ok',
    payload: { run_id: RUN_ID, vu: __VU, iter: __ITER },
  });
  const res = http.post(`${API}/v1/notifications`, body, {
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${API_KEY}`,
      'Idempotency-Key': key,
    },
  });
  check(res, { 'status is 202': (r) => r.status === 202 });
}
