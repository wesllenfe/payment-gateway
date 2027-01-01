import http from 'k6/http';

export const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
export const API_KEY = __ENV.API_KEY || 'sk_local_merchantA_7Xq2mV9pL4rT8sW1nB6cZ3dF5gH0jK';
export const RUN_ID = __ENV.RUN_ID || `${Date.now()}`;
export const REQUEST_TIMEOUT = __ENV.REQUEST_TIMEOUT || '5s';
export const PRE_ALLOCATED_VUS = Number(__ENV.PRE_ALLOCATED_VUS || 200);
export const MAX_VUS = Number(__ENV.MAX_VUS || 3000);

export function createPayment(idempotencyKey, amountInCents) {
  return http.post(`${BASE_URL}/payments`, JSON.stringify({ amountInCents, currency: 'BRL' }), {
    headers: {
      Authorization: `Bearer ${API_KEY}`,
      'Idempotency-Key': idempotencyKey,
      'Content-Type': 'application/json',
    },
    timeout: REQUEST_TIMEOUT,
    tags: { name: 'POST /payments' },
  });
}

export function required(name) {
  const value = __ENV[name];
  if (value === undefined || value === '') {
    throw new Error(`set ${name}`);
  }
  return value;
}
