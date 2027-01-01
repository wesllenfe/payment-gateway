import exec from 'k6/execution';
import { Counter } from 'k6/metrics';
import { createPayment, MAX_VUS, PRE_ALLOCATED_VUS, required, RUN_ID } from './common.js';

const REQUESTS_PER_KEY = Number(__ENV.REQUESTS_PER_KEY || 50);
const DIFFERENT_BODY_EVERY = Number(__ENV.DIFFERENT_BODY_EVERY || 10);
const outcomes = new Counter('same_key_outcomes');
const OUTCOMES = ['created', 'replayed', 'conflict_409', 'mismatch_422', 'server_error', 'timeout', 'connection_error',
  'other'];

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['min', 'med', 'avg', 'p(90)', 'p(95)', 'p(99)', 'max', 'count'],
  thresholds: Object.fromEntries(OUTCOMES.map((outcome) => [`same_key_outcomes{outcome:${outcome}}`, ['count>=0']])),
  scenarios: {
    same_key: {
      executor: 'constant-arrival-rate',
      rate: Number(required('RATE')),
      timeUnit: '1s',
      duration: __ENV.DURATION || '1m',
      preAllocatedVUs: PRE_ALLOCATED_VUS,
      maxVUs: MAX_VUS,
    },
  },
};

function outcomeOf(response) {
  if (response.status === 201) {
    return response.headers['Idempotent-Replayed'] === 'true' ? 'replayed' : 'created';
  }
  if (response.status === 409) return 'conflict_409';
  if (response.status === 422) return 'mismatch_422';
  if (response.status >= 500) return 'server_error';
  if (response.status === 0) return response.error_code === 1050 ? 'timeout' : 'connection_error';
  return 'other';
}

export default function () {
  const iteration = exec.scenario.iterationInTest;
  const key = `${RUN_ID}-hot-${Math.floor(iteration / REQUESTS_PER_KEY)}`;
  const amount = iteration % DIFFERENT_BODY_EVERY === DIFFERENT_BODY_EVERY - 1 ? 1501 : 1500;
  outcomes.add(1, { outcome: outcomeOf(createPayment(key, amount)) });
}
