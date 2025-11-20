import http from 'k6/http';
import { check } from 'k6';

// k6 load test for the BullMQ mail service.
//
// Benchmark scenario (default): 200 req/s for 30s = 6,000 requests against
// POST /api/mail/send, expecting 202 with p95 < 50ms and <1% failed requests.
// Smoke scenario (--env SMOKE=true): 5 VUs x 10 iterations = 50 requests for a
// quick sanity check. Scenarios are selected via env because k6 ignores
// --vus/--iterations on the CLI when the script defines `scenarios`.
//
// Each iteration uses a unique messageId (msg-<VU>-<ITER>) so BullMQ's jobId
// dedup never collapses two requests into one (which would make the 6,000
// Mailpit count check fail).

const BASE = __ENV.BASE_URL || 'http://127.0.0.1:3000';

export const options = {
  scenarios: __ENV.SMOKE
    ? {
        smoke: {
          executor: 'per-vu-iterations',
          vus: 5,
          iterations: 10,
          maxDuration: '30s',
        },
      }
    : {
        benchmark: {
          executor: 'constant-arrival-rate',
          rate: Number(__ENV.RATE) || 200,
          timeUnit: '1s',
          duration: __ENV.DURATION || '30s',
          preAllocatedVUs: 250,
          maxVUs: 500,
        },
      },
  thresholds: {
    http_req_duration: ['p(95)<50'],
    http_req_failed: ['rate<0.01'],
  },
};

export default function () {
  const res = http.post(
    `${BASE}/api/mail/send`,
    JSON.stringify({
      messageId: `msg-${__VU}-${__ITER}`,
      to: 'user@example.test',
      subject: 'Load Test Notification',
      body: 'Asynchronous delivery check',
    }),
    { headers: { 'Content-Type': 'application/json' } },
  );
  check(res, { '202 accepted': (r) => r.status === 202 });
}
