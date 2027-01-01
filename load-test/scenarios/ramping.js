import exec from 'k6/execution';
import { createPayment, MAX_VUS, PRE_ALLOCATED_VUS, required, RUN_ID } from './common.js';

const START_RATE = Number(required('START_RATE'));
const STEP_RATE = Number(required('STEP_RATE'));
const STEPS = Number(required('STEPS'));
const STEP_SECONDS = Number(__ENV.STEP_SECONDS || 60);

const stages = [];
for (let step = 0; step < STEPS; step++) {
  const rate = START_RATE + step * STEP_RATE;
  stages.push({ duration: '1s', target: rate });
  stages.push({ duration: `${STEP_SECONDS - 1}s`, target: rate });
}

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['min', 'med', 'avg', 'p(90)', 'p(95)', 'p(99)', 'max', 'count'],
  scenarios: {
    ramping: {
      executor: 'ramping-arrival-rate',
      startRate: START_RATE,
      timeUnit: '1s',
      preAllocatedVUs: PRE_ALLOCATED_VUS,
      maxVUs: MAX_VUS,
      stages,
    },
  },
};

export default function () {
  createPayment(`${RUN_ID}-${exec.scenario.iterationInTest}`, 1500);
}
