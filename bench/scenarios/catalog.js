// Catalog reads: GET /catalog/products/{id} with power-law IDs, and some list pages.
// RATE requests per second, WARMUP and DURATION in seconds. Used by E1 and E2
import { number, readCatalog, scenarios, summary, summaryTrendStats, thresholds } from './common.js';

export { setup } from './common.js';

const params = {
  RATE: number('RATE', 0.1, 100000),
  WARMUP: number('WARMUP', 0, 86400),
  DURATION: number('DURATION', 1, 86400),
};
const ENDPOINTS = ['product', 'list'];

const SCENARIOS = scenarios('reads', 'reads', params.RATE, params.WARMUP, params.DURATION);

export const options = {
  scenarios: SCENARIOS,
  thresholds: thresholds(SCENARIOS, ENDPOINTS),
  summaryTrendStats,
};

export function reads(data) {
  readCatalog(data);
}

export function handleSummary(data) {
  return summary('catalog', params, SCENARIOS, ENDPOINTS, data);
}
