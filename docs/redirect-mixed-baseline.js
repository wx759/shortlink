import http from 'k6/http';
import { check } from 'k6';
import { SharedArray } from 'k6/data';
import exec from 'k6/execution';

const links = new SharedArray('performance-shortlinks', () =>
  JSON.parse(open('./performance-shortlinks.json')).links
);
const rate = Number(__ENV.RATE || 10);
const uniqueOnce = __ENV.UNIQUE_ONCE === 'true';

if (links.length !== 100 || !Number.isInteger(rate) || rate < 1) {
  throw new Error('需要 100 条测试短链，且 RATE 必须是正整数');
}

export const options = {
  discardResponseBodies: true,
  scenarios: {
    redirect_mixed: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: __ENV.DURATION || '2m',
      preAllocatedVUs: Number(__ENV.VUS || 50),
    },
  },
  thresholds: {
    checks: ['rate==1'],
    http_req_failed: ['rate<0.01'],
    dropped_iterations: ['count==0'],
  },
  summaryTrendStats: ['avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const iteration = exec.scenario.iterationInTest;
  if (uniqueOnce && iteration >= links.length) {
    return;
  }
  // 每 400 次迭代：20 条热点各访问 16 次，其余 80 条各访问 1 次。
  // 乘 73 打散顺序，避免把热链接和普通链接集中在两个时间段。
  const slot = (iteration * 73) % 400;
  const link = uniqueOnce ? links[iteration] : (slot < 320 ? links[slot % 20] : links[20 + slot - 320]);
  const response = http.get(link.shortUrl, {
    redirects: 0,
    tags: { name: 'shortlink_redirect_mixed', trafficClass: link.trafficClass },
  });

  check(response, {
    '302 to expected location': (res) =>
      res.status === 302 && res.headers.Location === link.expectedLocation,
  });
}
