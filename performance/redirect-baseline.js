import http from 'k6/http';
import { check } from 'k6';

const shortUrl = __ENV.SHORT_URL;
const expectedLocation = __ENV.EXPECTED_LOCATION;
const rate = Number(__ENV.RATE || 10);

if (!shortUrl || !expectedLocation) {
  throw new Error('请设置 SHORT_URL 和 EXPECTED_LOCATION');
}
if (!Number.isInteger(rate) || rate < 1) {
  throw new Error('RATE 必须是大于 0 的整数');
}

export const options = {
  discardResponseBodies: true,
  scenarios: {
    redirect_baseline: {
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
  const response = http.get(shortUrl, {
    redirects: 0,
    tags: { name: 'shortlink_redirect' },
  });

  check(response, {
    '302 to expected location': (res) =>
      res.status === 302 && res.headers.Location === expectedLocation,
  });
}
