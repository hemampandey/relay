// Scenario 1: how fast can the API accept jobs?
//
// Sends POST /v1/jobs at a fixed RATE per second for DURATION and records
// the latency of every request. run.sh calls it at increasing rates until
// p99 goes above 50ms.
//
// "constant-arrival-rate" starts a new request every 1/RATE seconds no
// matter how slow the server is (an "open" model, like real users). A
// "closed" model (each virtual user waits for its response before sending
// the next) would quietly send fewer requests as the server slows down,
// hiding exactly the slowness we want to measure.
import http from 'k6/http';
import { check } from 'k6';

const RATE = Number(__ENV.RATE || 100);
const DURATION = __ENV.DURATION || '20s';
const API = __ENV.API_URL || 'http://api:8080';

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    enqueue: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      // Virtual users are k6's concurrent senders. If all are busy waiting
      // on slow responses, k6 records "dropped iterations" instead of
      // sending, which we report as a failure of that rate.
      preAllocatedVUs: Math.max(20, Math.ceil(RATE / 5)),
      maxVUs: Math.max(200, RATE),
    },
  },
};

const body = JSON.stringify({
  type: 'llm.completion',
  provider: 'mock',
  payload: { model: 'small', prompt: 'Generate 5 MCQs about photosynthesis' },
});
const params = { headers: { 'Content-Type': 'application/json', 'X-API-Key': 'dev-secret-key' } };

export default function () {
  const res = http.post(`${API}/v1/jobs`, body, params);
  check(res, { 'status is 202': (r) => r.status === 202 });
}

// Write the full raw summary to a file, and one readable line to stdout.
export function handleSummary(data) {
  const d = data.metrics.http_req_duration.values;
  const dropped = data.metrics.dropped_iterations ? data.metrics.dropped_iterations.values.count : 0;
  const line =
    `rate=${RATE}/s achieved=${data.metrics.http_reqs.values.rate.toFixed(1)}/s ` +
    `p50=${d.med.toFixed(2)}ms p95=${d['p(95)'].toFixed(2)}ms p99=${d['p(99)'].toFixed(2)}ms ` +
    `failed=${(data.metrics.http_req_failed.values.rate * 100).toFixed(2)}% dropped=${dropped}\n`;
  return { [__ENV.OUT || '/results/enqueue.json']: JSON.stringify(data, null, 2), stdout: line };
}
