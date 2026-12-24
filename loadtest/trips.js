import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';
import exec from 'k6/execution';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const PROFILE = __ENV.PROFILE || 'steady';
const DRIVERS = Number(__ENV.DRIVERS || 1000);
const WARMUP = 10;
const PAUSE = 5;

const PROFILES = {
  smoke: { rates: [50], duration: 10 },
  steady: { rates: [1000], duration: 60 },
  stress: { rates: [500, 1000, 2000, 2500, 3000], duration: 10 },
};

const profile = PROFILES[PROFILE];
if (!profile) {
  throw new Error(`unknown PROFILE ${PROFILE}, use one of: ${Object.keys(PROFILES).join(', ')}`);
}
const rates = __ENV.RATES ? __ENV.RATES.split(',').map(Number) : profile.rates;
const duration = Number(__ENV.DURATION || profile.duration);
if (!(duration > 0) || !(DRIVERS > 0) || !rates.every((rate) => rate > 0)) {
  throw new Error('RATES, DURATION and DRIVERS must be positive numbers');
}

const OPERATIONS = ['add_position', 'get_trip', 'list_positions', 'create_trip', 'finish_trip'];
const STATS = ['med', 'p(95)', 'p(99)', 'max'];

const failures = new Counter('failures');

function scenario(rate, startTime, seconds) {
  return {
    executor: 'constant-arrival-rate',
    exec: 'request',
    rate,
    timeUnit: '1s',
    duration: `${seconds}s`,
    startTime: `${startTime}s`,
    preAllocatedVUs: Math.min(100, rate),
    maxVUs: 400,
    gracefulStop: `${PAUSE}s`,
  };
}

function buildScenarios() {
  const scenarios = { warmup: scenario(Math.min(rates[0], 200), 0, WARMUP) };
  let start = WARMUP + PAUSE;
  rates.forEach((rate, i) => {
    scenarios[`step_${i}`] = scenario(rate, start, duration);
    start += duration + PAUSE;
  });
  return scenarios;
}

function buildThresholds() {
  const thresholds = {};
  const steps = rates.map((_, i) => `step_${i}`);
  for (const step of steps) {
    thresholds[`http_req_duration{scenario:${step}}`] = PROFILE === 'stress' ? ['max>=0'] : ['p(95)<100', 'p(99)<250'];
    thresholds[`http_reqs{scenario:${step}}`] = ['count>=0'];
    thresholds[`failures{scenario:${step}}`] = PROFILE === 'stress' ? ['count>=0'] : ['count==0'];
    thresholds[`dropped_iterations{scenario:${step}}`] = PROFILE === 'stress' ? ['count>=0'] : ['count==0'];
    for (const op of OPERATIONS) {
      thresholds[`http_req_duration{scenario:${step},op:${op}}`] = ['max>=0'];
      thresholds[`http_reqs{scenario:${step},op:${op}}`] = ['count>=0'];
    }
  }
  return thresholds;
}

export const options = {
  scenarios: buildScenarios(),
  thresholds: buildThresholds(),
  summaryTrendStats: STATS,
  setupTimeout: '120s',
  teardownTimeout: '120s',
};

function uuid() {
  return 'xxxxxxxx-xxxx-4xxx-8xxx-xxxxxxxxxxxx'.replace(/x/g, () => Math.floor(Math.random() * 16).toString(16));
}

function point() {
  return { latitude: 59.85 + Math.random() * 0.2, longitude: 30.15 + Math.random() * 0.4 };
}

function params(op) {
  return { headers: { 'Content-Type': 'application/json' }, tags: { op, name: op }, timeout: '10s' };
}

function tripBody() {
  return JSON.stringify({
    user_id: uuid(),
    driver_id: uuid(),
    start_point: point(),
    end_point: point(),
    price: 100 + Math.floor(Math.random() * 3000),
  });
}

function verify(response, op, status) {
  const ok = check(response, { [`${op} returned ${status}`]: (r) => r.status === status });
  if (!ok) {
    failures.add(1);
  }
  return ok;
}

function inBatches(items, send) {
  const responses = [];
  for (let i = 0; i < items.length; i += 20) {
    responses.push(...http.batch(items.slice(i, i + 20).map(send)));
  }
  return responses;
}

export function setup() {
  const drivers = Array.from({ length: DRIVERS });
  const responses = inBatches(drivers, () => ['POST', `${BASE_URL}/api/v1/trips`, tripBody(), params('setup')]);
  const trips = responses.filter((r) => r.status === 201).map((r) => r.json('id'));
  if (trips.length !== DRIVERS) {
    exec.test.abort(`setup created ${trips.length} of ${DRIVERS} trips`);
  }
  return { trips };
}

export function teardown(data) {
  inBatches(data.trips, (id) => ['POST', `${BASE_URL}/api/v1/trips/${id}/finish`, null, params('teardown')]);
}

let pendingTrip = null;

function lifecycle() {
  if (pendingTrip === null) {
    const response = http.post(`${BASE_URL}/api/v1/trips`, tripBody(), params('create_trip'));
    if (verify(response, 'create_trip', 201)) {
      pendingTrip = response.json('id');
    }
    return;
  }
  const id = pendingTrip;
  pendingTrip = null;
  verify(http.post(`${BASE_URL}/api/v1/trips/${id}/finish`, null, params('finish_trip')), 'finish_trip', 200);
}

export function request(data) {
  const id = data.trips[Math.floor(Math.random() * data.trips.length)];
  const url = `${BASE_URL}/api/v1/trips/${id}`;
  const dice = Math.random() * 100;
  if (dice < 80) {
    const body = JSON.stringify({ coordinates: point(), recorded_at: new Date().toISOString() });
    verify(http.post(`${url}/positions`, body, params('add_position')), 'add_position', 201);
  } else if (dice < 90) {
    verify(http.get(url, params('get_trip')), 'get_trip', 200);
  } else if (dice < 94) {
    verify(http.get(`${url}/positions`, params('list_positions')), 'list_positions', 200);
  } else {
    lifecycle();
  }
}

function row(metrics, label, target, step, op) {
  const selector = op ? `{scenario:${step},op:${op}}` : `{scenario:${step}}`;
  const value = (name, stat) => {
    const metric = metrics[`${name}${selector}`];
    return metric && metric.values[stat] !== undefined ? metric.values[stat] : 0;
  };
  const count = value('http_reqs', 'count');
  const stat = (name) => (count === 0 ? null : Number(value('http_req_duration', name).toFixed(1)));
  return {
    label,
    target_rps: target,
    rps: Number((count / duration).toFixed(1)),
    p50_ms: stat('med'),
    p95_ms: stat('p(95)'),
    p99_ms: stat('p(99)'),
    max_ms: stat('max'),
    failed: op ? null : value('failures', 'count'),
    dropped: op ? null : value('dropped_iterations', 'count'),
  };
}

function table(title, rows, columns) {
  const cell = (value) => (value === null ? '-' : String(value));
  return [
    `| ${title} | ${columns.join(' | ')} |`,
    `|${'---|'.repeat(columns.length + 1)}`,
    ...rows.map((r) => `| ${r.label} | ${columns.map((c) => cell(r[c])).join(' | ')} |`),
  ].join('\n');
}

export function handleSummary(data) {
  const steps = rates.map((rate, i) => ({
    ...row(data.metrics, `${rate}`, rate, `step_${i}`),
    operations: OPERATIONS.map((op) => row(data.metrics, op, null, `step_${i}`, op)),
  }));
  const latency = ['rps', 'p50_ms', 'p95_ms', 'p99_ms', 'max_ms'];
  const parts = [table('target rps', steps, [...latency, 'failed', 'dropped'])];
  if (steps.length === 1) {
    parts.push(table('operation', steps[0].operations, latency));
  }
  const result = { profile: PROFILE, duration_s: duration, drivers: DRIVERS, steps };
  const output = { stdout: `\n${parts.join('\n\n')}\n` };
  if (__ENV.RESULT) {
    output[__ENV.RESULT] = JSON.stringify(result, null, 2);
  }
  return output;
}
