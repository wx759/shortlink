import http from 'k6/http';
import { check } from 'k6';

const url = __ENV.SHORT_URL;
const expected = __ENV.EXPECTED_LOCATION;
const vus = Number(__ENV.VUS || 20);
if (!/^http:\/\/(?:127\.0\.0\.1|localhost)(?::\d+)?\//.test(url || '') || !expected || ![20, 50, 100].includes(vus)) {
  throw new Error('需要本地 SHORT_URL、EXPECTED_LOCATION，且 VUS 只能为 20、50 或 100');
}
export const options = {
  discardResponseBodies: true,
  scenarios: { burst: { executor: 'per-vu-iterations', vus, iterations: 1, maxDuration: '45s' } },
  thresholds: { checks: ['rate==1'], http_reqs: ['count==' + vus] },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const res = http.get(url, { redirects: 0, tags: { name: 'cache-stampede' } });
  check(res, { '302 to expected location': (r) => r.status === 302 && r.headers.Location === expected });
}
