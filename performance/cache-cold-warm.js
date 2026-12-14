import http from 'k6/http';
import { check } from 'k6';
import exec from 'k6/execution';
import { Trend } from 'k6/metrics';

const links = JSON.parse(open('../docs/performance-shortlinks.json')).links.slice(0, 20);
if (links.length !== 20) throw new Error('需要 20 条有效短链');
const coldMs = new Trend('cache_cold_ms', true);
const warmMs = new Trend('cache_warm_ms', true);

export const options = {
  discardResponseBodies: true,
  scenarios: { pairs: { executor: 'per-vu-iterations', vus: 20, iterations: 1, maxDuration: '45s' } },
  thresholds: { checks: ['rate==1'], http_reqs: ['count==40'] },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const link = links[exec.vu.idInTest - 1];
  for (const [phase, trend] of [['cold', coldMs], ['warm', warmMs]]) {
    const res = http.get(link.shortUrl, { redirects: 0, tags: { name: 'cache-cold-warm', phase } });
    trend.add(res.timings.duration);
    check(res, { [phase + ' 302 to expected location']: (r) =>
      r.status === 302 && r.headers.Location === link.expectedLocation }, { phase });
  }
}
