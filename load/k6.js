import http from 'k6/http';
import { Rate } from 'k6/metrics';
const ids = JSON.parse(open('./ids.json'));
const available = new Rate('available');
const fast = new Rate('fast');
const rate = Number(__ENV.RATE || 100);
export const options = {
  scenarios: { predict: {
    executor: 'constant-arrival-rate', rate, timeUnit: '1s',
    duration: __ENV.DURATION || '1m', preAllocatedVUs: Math.ceil(rate * 0.4) + 10,
    maxVUs: Math.ceil(rate * 0.8) + 50,
  }},
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
  thresholds: { available: ['rate>=0.995'], fast: ['rate>=0.99'], dropped_iterations: ['count==0'] },
};
export default function () {
  const id = ids[Math.floor(Math.random() * ids.length)];
  const r = http.get(__ENV.BASE_URL + '/simple_predict?item_id=' + id);
  available.add(r.status > 0 && r.status < 500);
  fast.add(r.status > 0 && r.timings.duration <= 400);
}
