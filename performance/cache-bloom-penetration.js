import http from 'k6/http';
import { check } from 'k6';
import exec from 'k6/execution';

const origin = __ENV.BASE_URL || 'http://127.0.0.1:8003';
const runId = __ENV.RUN_ID;
if (!/^http:\/\/(?:127\.0\.0\.1|localhost)(?::\d+)?$/.test(origin) || !/^[a-f0-9]{12,32}$/.test(runId || '')) {
  throw new Error('需要本地 BASE_URL 和 12–32 位十六进制 RUN_ID');
}
export const options = {
  discardResponseBodies: true,
  scenarios: {
    missing: { executor: 'constant-arrival-rate', rate: 20, timeUnit: '1s', duration: '50s', preAllocatedVUs: 20 },
  },
  thresholds: { checks: ['rate==1'], http_reqs: ['count==1000'], dropped_iterations: ['count==0'] },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const i = exec.scenario.iterationInTest;
  if (i >= 1000) return;
  const res = http.get(origin + '/perf-missing-' + runId + '-' + i, { redirects: 0, tags: { name: 'cache-bloom' } });
  check(res, { '302 to notfound': (r) => r.status === 302 &&
    (r.headers.Location === '/page/notfound' || r.headers.Location === origin + '/page/notfound') });
}
