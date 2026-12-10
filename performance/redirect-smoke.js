
import http from 'k6/http';
import { check } from 'k6';

// 测试目标地址，通过命令行传入
const SHORT_URL = __ENV.SHORT_URL;

if (!SHORT_URL) {
  throw new Error('请设置 SHORT_URL 环境变量');
}

export const options = {
  scenarios: {
    smoke_test: {
      // 固定虚拟用户数量
      executor: 'constant-vus',

      // 模拟 5 个用户
      vus: 5,

      // 持续测试 30 秒
      duration: '30s',
    },
  },

  // 禁止自动跟随 HTTP 重定向
  maxRedirects: 0,

  // 不保留响应体，减少压测工具自身的内存开销
  discardResponseBodies: true,

  // 基础正确性要求
  thresholds: {
    checks: ['rate>0.99'],
    http_req_failed: ['rate<0.01'],
  },

  // 额外统计 P99
  summaryTrendStats: [
    'avg',
    'min',
    'med',
    'max',
    'p(90)',
    'p(95)',
    'p(99)',
  ],
};

export default function () {
  const response = http.get(SHORT_URL, {
    redirects: 0,
    tags: {
      name: 'shortlink_redirect',
    },
  });

  check(response, {
    'HTTP status is 302': (r) => r.status === 302,

    'Location header exists': (r) =>
      Boolean(r.headers.Location || r.headers.location),
  });
}
