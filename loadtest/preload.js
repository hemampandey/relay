// Submits COUNT jobs as fast as possible. Used by the worker-scaling
// scenario to fill the queue before any worker starts.
import http from 'k6/http';
import { check } from 'k6';

const API = __ENV.API_URL || 'http://api:8080';

export const options = {
  discardResponseBodies: true,
  scenarios: {
    preload: {
      // "shared-iterations": COUNT requests in total, split among 50
      // virtual users, each sending its next one as soon as the last returns.
      executor: 'shared-iterations',
      vus: 50,
      iterations: Number(__ENV.COUNT || 1000),
      maxDuration: '10m',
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
  check(http.post(`${API}/v1/jobs`, body, params), { 'status is 202': (r) => r.status === 202 });
}

export function handleSummary(data) {
  const failed = data.metrics.http_req_failed.values.rate;
  return { stdout: `preloaded ${data.metrics.http_reqs.values.count} jobs (failed ${(failed * 100).toFixed(2)}%)\n` };
}
