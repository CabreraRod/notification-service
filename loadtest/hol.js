// k6 head-of-line benchmark: healthy and hanging webhook traffic at fixed rates.
//
//   healthy  HEALTHY_RATE/s to fakereceiver mode=ok       (answers at once)
//   hanging  HANG_RATE/s    to fakereceiver mode=timeout  (holds 30 s; the worker gives up at 5 s)
//
// The question is what the hanging traffic does to the healthy traffic's
// end-to-end latency and throughput. Notifications are spread across
// partitions by id, not by receiver, so both kinds share every partition.
// Use loadtest/hol.sh, which starts a fresh stack, runs this, waits for the
// healthy notifications and runs loadtest/hol_report.sql.
import http from 'k6/http';
import { check } from 'k6';

const API = __ENV.API || 'http://api:8080';
const API_KEY = __ENV.API_KEY || 'dev-api-key';
const RUN_ID = __ENV.RUN_ID || 'hol1';
const DURATION = __ENV.DURATION || '60s';
const HEALTHY_RATE = Number(__ENV.HEALTHY_RATE || 100);
const HANG_RATE = Number(__ENV.HANG_RATE || 0);

function scenario(rate, kind) {
  return {
    executor: 'constant-arrival-rate',
    rate,
    timeUnit: '1s',
    duration: DURATION,
    preAllocatedVUs: 50,
    maxVUs: 1000,
    exec: kind,
  };
}

const scenarios = { healthy: scenario(HEALTHY_RATE, 'healthy') };
if (HANG_RATE > 0) scenarios.hanging = scenario(HANG_RATE, 'hanging');

export const options = {
  scenarios,
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

function send(kind, mode) {
  const body = JSON.stringify({
    channel: 'webhook',
    recipient: `http://fakereceiver:8090/hook?mode=${mode}`,
    payload: { run_id: RUN_ID, kind, vu: __VU, iter: __ITER },
  });
  const res = http.post(`${API}/v1/notifications`, body, {
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${API_KEY}`,
      'Idempotency-Key': `${RUN_ID}-${kind}-${__VU}-${__ITER}`,
    },
  });
  check(res, { 'status is 202': (r) => r.status === 202 });
}

export function healthy() {
  send('healthy', 'ok');
}

export function hanging() {
  send('hanging', 'timeout');
}
