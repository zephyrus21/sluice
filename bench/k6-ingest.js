// Open-model load test: fixed arrival rate, so latency is not hidden by slow responses.
// Run: API_KEY=... RATE=2000 k6 run bench/k6-ingest.js
import http from 'k6/http';
import { Counter } from 'k6/metrics';
import exec from 'k6/execution';

const RATE = Number(__ENV.RATE || 2000);
const URL = __ENV.URL || 'http://localhost:8080/v1/events';
const EVENTS_PER_REQUEST = 50;

const accepted = new Counter('events_accepted');

export const options = {
  summaryTrendStats: ['avg', 'p(50)', 'p(99)', 'max'],
  scenarios: {
    ingest: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: '30s',
      preAllocatedVUs: 100,
      maxVUs: 1000,
    },
  },
};

// Unique per run, so a rerun inside the dedup window is not counted as duplicates.
export function setup() {
  return { run: Date.now().toString(36) };
}

export default function (data) {
  const iter = exec.scenario.iterationInTest;
  const now = Math.floor(Date.now() / 1000);
  const events = [];
  for (let i = 0; i < EVENTS_PER_REQUEST; i++) {
    events.push({
      event_id: `${data.run}-${iter}-${i}`,
      event_name: 'purchase',
      event_time: now,
      source_url: 'https://shop.example/checkout',
      consent: { marketing: true, analytics: true },
      user: {
        email: 'bench@example.com',
        phone: '+1 (650) 555-1212',
        client_ip: '1.2.3.4',
        user_agent: 'k6',
      },
      custom: { value: 19.99, currency: 'usd' },
    });
  }

  const res = http.post(
    URL,
    JSON.stringify({ tenant_id: 'bench', events }),
    {
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${__ENV.API_KEY}`,
      },
    },
  );
  if (res.status === 200) {
    accepted.add(res.json('accepted'));
  }
}
