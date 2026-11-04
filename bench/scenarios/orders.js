// Orders: POST /orders with one to three lines, NO_STOCK_SHARE of them with a product that has
// no stock. RATE orders per second, WARMUP and DURATION in seconds. Used by E3, E4 and E5
import { number, placeOrder, scenarios, summary, summaryTrendStats, thresholds } from './common.js';

export { setup } from './common.js';

const params = {
  RATE: number('RATE', 0.1, 100000),
  WARMUP: number('WARMUP', 0, 86400),
  DURATION: number('DURATION', 1, 86400),
  NO_STOCK_SHARE: number('NO_STOCK_SHARE', 0, 1),
};
const ENDPOINTS = ['order'];

const SCENARIOS = scenarios('orders', 'orders', params.RATE, params.WARMUP, params.DURATION);

export const options = {
  scenarios: SCENARIOS,
  thresholds: thresholds(SCENARIOS, ENDPOINTS),
  summaryTrendStats,
};

export function orders(data) {
  placeOrder(data, params.NO_STOCK_SHARE);
}

export function handleSummary(data) {
  return summary('orders', params, SCENARIOS, ENDPOINTS, data);
}
