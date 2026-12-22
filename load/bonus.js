import http from 'k6/http';
import { Rate, Trend, Counter } from 'k6/metrics';
import { sleep } from 'k6';

const okTime = new Trend('success_ms', true);
const errors = new Rate('error_fraction');
const rejected = new Counter('queue_rejections');
const recovery = new Trend('recovery_ms', true);
const rate = Number(__ENV.RATE || 500);
const seconds = Number(__ENV.SECONDS || 15);
const url = __ENV.BASE_URL + '/predict';
const optionsHTTP = { headers: { 'Content-Type': 'application/json' } };
const body = JSON.stringify({
  seller_id: 1, is_verified_seller: false, item_id: 1, name: 'Phone',
  description: 'Test', category: 1, images_qty: 1,
});

export const options = {
  scenarios: {
    stress: { executor: 'constant-arrival-rate', rate, timeUnit: '1s',
      duration: seconds + 's', preAllocatedVUs: 400, maxVUs: 500 },
    after: { executor: 'shared-iterations', vus: 1, iterations: 1,
      startTime: seconds + 's', exec: 'probe', maxDuration: '35s' },
  },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
  thresholds: { dropped_iterations: ['count==0'], recovery_ms: ['max<30000'] },
};

export default function () {
  const r = http.post(url, body, optionsHTTP);
  errors.add(r.status !== 200);
  if (r.status === 200) okTime.add(r.timings.duration);
  rejected.add(r.status === 503 && !!r.headers['Retry-After'] ? 1 : 0);
}

export function probe() {
  const start = Date.now();
  let streak = 0;
  while (Date.now() - start < 30000) {
    const r = http.post(url, body, optionsHTTP);
    streak = r.status === 200 && r.timings.duration <= 400 ? streak + 1 : 0;
    if (streak === 3) {
      recovery.add(Date.now() - start);
      return;
    }
    sleep(0.1);
  }
  recovery.add(30000);
}
