import exec from 'k6/execution';
import { createPayment, MAX_VUS, PRE_ALLOCATED_VUS, required, RUN_ID } from './common.js';

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['min', 'med', 'avg', 'p(90)', 'p(95)', 'p(99)', 'max', 'count'],
  scenarios: {
    constant: {
      executor: 'constant-arrival-rate',
      rate: Number(required('RATE')),
      timeUnit: '1s',
      duration: __ENV.DURATION || '5m',
      preAllocatedVUs: PRE_ALLOCATED_VUS,
      maxVUs: MAX_VUS,
    },
  },
};

export default function () {
  createPayment(`${RUN_ID}-${exec.scenario.iterationInTest}`, 1500);
}
