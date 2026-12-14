import http from 'k6/http';
import { check } from 'k6';

const url = __ENV.SHORT_URL;
const origin = (url || '').match(/^http:\/\/(?:127\.0\.0\.1|localhost)(?::\d+)?(?=\/)/)?.[0];
if (!origin) throw new Error('需要本地无效测试短链 SHORT_URL');
export const options = {
  discardResponseBodies: true,
  scenarios: { repeated: { executor: 'per-vu-iterations', vus: 1, iterations: 100, maxDuration: '45s' } },
  thresholds: { checks: ['rate==1'], http_reqs: ['count==100'] },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const res = http.get(url, { redirects: 0, tags: { name: 'cache-null-value' } });
  check(res, { '302 to notfound': (r) => r.status === 302 &&
    (r.headers.Location === '/page/notfound' || r.headers.Location === origin + '/page/notfound') });
}
