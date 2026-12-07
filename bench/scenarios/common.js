import http from 'k6/http';
import { SharedArray } from 'k6/data';
import { Counter } from 'k6/metrics';

const CATALOG_URL = __ENV.CATALOG_URL;
const ORDERS_URL = __ENV.ORDERS_URL;

// Share of catalog reads that ask for a list page instead of one product, and how many pages
// of LIST_LIMIT products the lists pick from. Fixed in every run, see docs/PLAN.md
const LIST_SHARE = 0.1;
const LIST_PAGES = 50;
const LIST_LIMIT = 20;
const MAX_LINES = 3;
const CUSTOMERS = 10000;
// PRODUCT_COUNT in catalog/seed.py
const PRODUCTS = 100000;

const TREND_STATS = ['min', 'med', 'avg', 'p(90)', 'p(95)', 'p(99)', 'max'];

const orderStatuses = new Counter('order_statuses');

export function number(name, min, max) {
  const raw = __ENV[name];
  const value = Number(raw);
  if (raw === undefined || raw === '' || !Number.isFinite(value) || value < min || value > max) {
    throw new Error(`${name} must be a number from ${min} to ${max}, got ${raw}`);
  }
  return value;
}

// Written by make seed, sorted ascending
const zeroStock = new SharedArray('zero_stock', () => {
  const ids = JSON.parse(open('/bench/results/zero_stock.json'));
  if (ids.length === 0) throw new Error('bench/results/zero_stock.json is empty, run make seed');
  return ids;
});

function hasNoStock(productId) {
  let low = 0;
  let high = zeroStock.length - 1;
  while (low <= high) {
    const middle = (low + high) >> 1;
    if (zeroStock[middle] === productId) return true;
    if (zeroStock[middle] < productId) low = middle + 1;
    else high = middle - 1;
  }
  return false;
}

// Power law with exponent 1 over 1..count: P(id <= k) = ln(k + 1) / ln(count + 1), so ID 1 is
// the most requested and the lowest 1 % of IDs get about 60 % of the requests at 100,000 products
function hotId(count) {
  return Math.floor(Math.exp(Math.random() * Math.log(count + 1)));
}

function randomId(count) {
  return 1 + Math.floor(Math.random() * count);
}

// A warm-up scenario followed by the measured one, both at the same constant arrival rate.
// The rate is per minute so that a share of RATE does not have to be a whole number per second.
// VUs cover 2 s of latency at the rate. Past that the system is saturated, and k6 counts the
// requests it could not start as dropped_iterations instead of growing until it runs out of memory.
// VUs for 0.5 s exist before the start, because k6 drops iterations while it creates VUs mid-run
export function scenarios(name, exec, rate, warmup, duration) {
  const perMinute = Math.round(rate * 60);
  if (perMinute === 0) return {};
  const base = {
    executor: 'constant-arrival-rate',
    exec,
    rate: perMinute,
    timeUnit: '1m',
    preAllocatedVUs: Math.max(50, Math.ceil(rate / 2)),
    maxVUs: Math.max(100, Math.ceil(rate * 2)),
  };
  const result = {
    [name]: { ...base, startTime: `${warmup}s`, duration: `${duration}s`, tags: { phase: 'measure' } },
  };
  if (warmup > 0) {
    result[`${name}_warmup`] = { ...base, duration: `${warmup}s`, tags: { phase: 'warmup' } };
  }
  return result;
}

// Puts the measured phase, and each endpoint and order status in it, into the summary data.
// dropped_iterations carries only the scenario name, not the phase tag
export function thresholds(scenarios, endpoints) {
  const result = {
    'http_reqs{phase:measure}': ['count>=0'],
    'http_req_failed{phase:measure}': ['rate>=0'],
    'http_req_duration{phase:measure}': ['max>=0'],
  };
  for (const name of measured(scenarios)) {
    result[`dropped_iterations{scenario:${name}}`] = ['count>=0'];
  }
  for (const endpoint of endpoints) {
    result[`http_reqs{phase:measure,endpoint:${endpoint}}`] = ['count>=0'];
    result[`http_req_failed{phase:measure,endpoint:${endpoint}}`] = ['rate>=0'];
    result[`http_req_duration{phase:measure,endpoint:${endpoint}}`] = ['max>=0'];
  }
  if (endpoints.includes('order')) {
    for (const status of ['pending', 'paid', 'rejected']) {
      result[`order_statuses{phase:measure,status:${status}}`] = ['count>=0'];
    }
  }
  return result;
}

function measured(scenarios) {
  return Object.keys(scenarios).filter((name) => !name.endsWith('_warmup'));
}

export const summaryTrendStats = TREND_STATS;

// No request to catalog: after a warm-up above the knee the sync driver is still working through
// its backlog for minutes, and a request here would wait behind it and abort the measured run
export function setup() {
  return { products: PRODUCTS };
}

export function readCatalog(data) {
  if (Math.random() < LIST_SHARE) {
    const offset = (hotId(LIST_PAGES) - 1) * LIST_LIMIT;
    http.get(`${CATALOG_URL}/catalog/products?limit=${LIST_LIMIT}&offset=${offset}`, {
      tags: { endpoint: 'list', name: 'GET /catalog/products' },
    });
  } else {
    http.get(`${CATALOG_URL}/catalog/products/${hotId(data.products)}`, {
      tags: { endpoint: 'product', name: 'GET /catalog/products/{id}' },
    });
  }
}

// One to three lines of one unit each, products drawn uniformly so that stock runs down evenly.
// With probability noStockShare one line is a product seeded with no stock, which rejects the order
export function placeOrder(data, noStockShare) {
  const count = 1 + Math.floor(Math.random() * MAX_LINES);
  const productIds = [];
  if (Math.random() < noStockShare) {
    productIds.push(zeroStock[Math.floor(Math.random() * zeroStock.length)]);
  }
  while (productIds.length < count) {
    const productId = randomId(data.products);
    if (!hasNoStock(productId) && !productIds.includes(productId)) productIds.push(productId);
  }
  const body = {
    customer_id: randomId(CUSTOMERS),
    lines: productIds.map((productId) => ({ product_id: productId, quantity: 1 })),
  };
  const response = http.post(`${ORDERS_URL}/orders`, JSON.stringify(body), {
    headers: { 'Content-Type': 'application/json' },
    tags: { endpoint: 'order', name: 'POST /orders' },
  });
  if (response.status === 201) {
    orderStatuses.add(1, { status: response.json('status') });
  }
}

function metric(data, name, tags) {
  const entry = data.metrics[`${name}{${tags}}`];
  return entry === undefined ? {} : entry.values;
}

function requests(data, tags, duration) {
  const count = metric(data, 'http_reqs', tags).count || 0;
  const failed = metric(data, 'http_req_failed', tags);
  const latency = metric(data, 'http_req_duration', tags);
  const latencyMs = {};
  for (const stat of TREND_STATS) {
    if (latency[stat] !== undefined) latencyMs[stat] = Number(latency[stat].toFixed(3));
  }
  return {
    count,
    rate_per_second: Number((count / duration).toFixed(2)),
    error_rate: failed.rate === undefined ? 0 : Number(failed.rate.toFixed(5)),
    errors: failed.passes || 0,
    latency_ms: latencyMs,
  };
}

// Measured phase only. Goes to stdout as JSON, redirected into a file by whoever runs k6
export function summary(scenario, params, scenarios, endpoints, data) {
  const duration = params.DURATION;
  let dropped = 0;
  for (const name of measured(scenarios)) {
    dropped += metric(data, 'dropped_iterations', `scenario:${name}`).count || 0;
  }
  const result = {
    scenario,
    params,
    started_at: new Date(Date.now() - data.state.testRunDurationMs).toISOString(),
    total_seconds: Number((data.state.testRunDurationMs / 1000).toFixed(1)),
    dropped_iterations: dropped,
    ...requests(data, 'phase:measure', duration),
    endpoints: {},
  };
  for (const endpoint of endpoints) {
    result.endpoints[endpoint] = requests(data, `phase:measure,endpoint:${endpoint}`, duration);
  }
  if (endpoints.includes('order')) {
    result.order_statuses = {};
    for (const status of ['pending', 'paid', 'rejected']) {
      result.order_statuses[status] =
        metric(data, 'order_statuses', `phase:measure,status:${status}`).count || 0;
    }
  }
  const latency = result.latency_ms;
  const line =
    `${scenario}: ${result.rate_per_second}/s measured, p50 ${latency.med} ms, ` +
    `p99 ${latency['p(99)']} ms, errors ${(result.error_rate * 100).toFixed(2)} %, ` +
    `dropped ${result.dropped_iterations}\n`;
  return { stdout: JSON.stringify(result, null, 2) + '\n', stderr: line };
}
