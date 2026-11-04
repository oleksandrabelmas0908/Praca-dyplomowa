// Catalog reads and orders at the same time, as two independent arrival rates: READ_SHARE of
// RATE are reads as in catalog.js, the rest orders as in orders.js. Used by E1
import {
  number,
  placeOrder,
  readCatalog,
  scenarios,
  summary,
  summaryTrendStats,
  thresholds,
} from './common.js';

export { setup } from './common.js';

const params = {
  RATE: number('RATE', 0.1, 100000),
  WARMUP: number('WARMUP', 0, 86400),
  DURATION: number('DURATION', 1, 86400),
  READ_SHARE: number('READ_SHARE', 0, 1),
  NO_STOCK_SHARE: number('NO_STOCK_SHARE', 0, 1),
};
const ENDPOINTS = ['product', 'list', 'order'];
const readRate = params.RATE * params.READ_SHARE;

const SCENARIOS = {
  ...scenarios('reads', 'reads', readRate, params.WARMUP, params.DURATION),
  ...scenarios('orders', 'orders', params.RATE - readRate, params.WARMUP, params.DURATION),
};

export const options = {
  scenarios: SCENARIOS,
  thresholds: thresholds(SCENARIOS, ENDPOINTS),
  summaryTrendStats,
};

export function reads(data) {
  readCatalog(data);
}

export function orders(data) {
  placeOrder(data, params.NO_STOCK_SHARE);
}

export function handleSummary(data) {
  return summary('mixed', params, SCENARIOS, ENDPOINTS, data);
}
