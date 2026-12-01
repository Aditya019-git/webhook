import http from 'k6/http';
import { check } from 'k6';

// Grafana k6 Load Test for 1 TB/Day Webhook Ingestion Service
// Simulates 90% unique ~4 KB JSON payloads + 10% duplicate retries across concurrent Virtual Users.
//
// Run locally:
//   k6 run loadtest/k6-webhook-load.js
// Or via Docker (zero install):
//   docker run --rm -i --add-host=host.docker.internal:host-gateway grafana/k6 run - < loadtest/k6-webhook-load.js

export const options = {
  stages: [
    { duration: '15s', target: 50 },   // Warm up JVM + JIT compiler
    { duration: '45s', target: 200 },  // Sustained high concurrency (~12-60+ MB/s depending on machine)
    { duration: '15s', target: 0 },    // Ramp down gracefully
  ],
  thresholds: {
    http_req_failed: ['rate<0.01'],     // < 1% errors
    http_req_duration: ['p(95)<50'],    // 95% of requests under 50ms
  },
};

const BASE_URL = __ENV.TARGET_URL || 'http://localhost:8080/api/v1/webhooks';
const PAYLOAD_PADDING = 'A'.repeat(3800); // ~4 KB JSON payload per webhook
let recentKeys = [];

export default function () {
  const isDuplicateRetry = recentKeys.length > 0 && Math.random() < 0.10;
  let key;

  if (isDuplicateRetry) {
    key = recentKeys[Math.floor(Math.random() * recentKeys.length)];
  } else {
    key = `k6-vu${__VU}-iter${__ITER}-${Date.now()}`;
    recentKeys.push(key);
    if (recentKeys.length > 200) {
      recentKeys.shift();
    }
  }

  const body = JSON.stringify({
    event_id: key,
    event_type: 'security.audit.event',
    source: 'k6-load-generator',
    timestamp: new Date().toISOString(),
    data: PAYLOAD_PADDING,
  });

  const res = http.post(BASE_URL, body, {
    headers: {
      'Content-Type': 'application/json',
      'X-Idempotency-Key': key,
    },
  });

  check(res, {
    'HTTP 200 OK': (r) => r.status === 200,
  });
}
