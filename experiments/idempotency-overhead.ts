/**
 * What the idempotency path costs: POST /v1/orders with and without an
 * Idempotency-Key, sequentially and with concurrent clients.
 */
import type { AddressInfo } from 'node:net';
import { buildApp } from '../src/api/app.js';
import { freshDb, ms, percentile, report, table } from './lib.js';

const REQUESTS = Number(process.env.REQUESTS ?? 2_000);

const { db, drop } = await freshDb('idem');
const app = buildApp({ db });
await app.listen({ port: 0, host: '127.0.0.1' });
const url = `http://127.0.0.1:${(app.server.address() as AddressInfo).port}/v1/orders`;

async function post(i: number, withKey: boolean, tag: string): Promise<number> {
  const t = performance.now();
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...(withKey ? { 'idempotency-key': `${tag}-${i}` } : {}) },
    body: JSON.stringify({ customer_id: `c${i}`, amount_minor: 100, currency: 'INR' }),
  });
  await res.arrayBuffer();
  return performance.now() - t;
}

async function measure(withKey: boolean, clients: number, tag: string) {
  const latencies: number[] = [];
  let next = 0;
  const t0 = performance.now();
  await Promise.all(
    Array.from({ length: clients }, async () => {
      while (next < REQUESTS) latencies.push(await post(next++, withKey, tag));
    }),
  );
  const seconds = (performance.now() - t0) / 1000;
  return { withKey, clients, p50: percentile(latencies, 0.5), p99: percentile(latencies, 0.99), rps: REQUESTS / seconds };
}

// Warm up connections and JIT.
for (let i = 0; i < 200; i++) await post(i, i % 2 === 0, 'warm');

const results = [];
for (const clients of [1, 16]) {
  results.push(await measure(false, clients, `plain${clients}`));
  results.push(await measure(true, clients, `key${clients}`));
}
// Replays: the same keys again return stored responses.
const replay = await measure(true, 16, 'key16');

await app.close();
await drop();

await report(
  'idempotency',
  'Idempotency path overhead',
  [
    `${REQUESTS} POST /v1/orders per row. "Key" inserts the key row, then stores the response, in the order's transaction.`,
    '',
    table(
      ['Clients', 'Path', 'p50', 'p99', 'Requests / s'],
      [
        ...results.map((r) => [r.clients, r.withKey ? 'with key' : 'plain', ms(r.p50), ms(r.p99), r.rps.toFixed(0)]),
        [replay.clients, 'replay (stored response)', ms(replay.p50), ms(replay.p99), replay.rps.toFixed(0)],
      ],
    ),
  ].join('\n'),
  { results, replay },
);
process.exit(0);
