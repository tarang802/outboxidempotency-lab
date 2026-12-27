/**
 * Ordered versus unordered delivery delay under endpoint failures. Ordered mode
 * keeps one in-flight delivery per ordering key, so a failing event holds back
 * every later event for the same key.
 */
import { createEndpoint, type OrderingMode } from '../src/endpoints.js';
import { startReceiver } from '../src/receiver/simulator.js';
import { startRelay } from '../src/relay/relay.js';
import { startWorker } from '../src/delivery/worker.js';
import { deliveryDelays, freshDb, insertOrders, ms, percentile, report, table, unsettled, waitUntil } from './lib.js';

const EVENTS = Number(process.env.EVENTS ?? 400);
const KEYS = Number(process.env.KEYS ?? 20);
const RATES = [0, 0.1, 0.3];

const results = [];
for (const failureRate of RATES) {
  for (const mode of ['unordered', 'ordered'] as OrderingMode[]) {
    const { db, drop } = await freshDb('ordering');
    const receiver = await startReceiver({ db });
    const e = await createEndpoint(db, {
      tenantId: 'default',
      url: receiver.urlFor('o'),
      eventTypes: ['order.created'],
      maxConcurrency: 32,
      orderingMode: mode,
    });
    receiver.configure('o', { secrets: [e.secret_current], failureRate, latencyMs: [2, 20] });
    const relay = startRelay(db, { pollMs: 20 });
    const worker = startWorker(db, {
      concurrency: 32,
      pollMs: 10,
      maxAttempts: 30,
      backoff: { baseMs: 100, capMs: 1_000 },
      breaker: { threshold: 10_000, cooldownMs: 1_000 },
    });
    const t0 = Date.now();
    for (let i = 0; i < EVENTS; i += 10) {
      await insertOrders(db, 10, (j) => `key_${(i + j) % KEYS}`);
      await new Promise((r) => setTimeout(r, 50));
    }
    await waitUntil(async () => (await unsettled(db)) === 0);
    const drainMs = Date.now() - t0;
    await Promise.all([relay.stop(), worker.stop()]);
    const delays = await deliveryDelays(db);
    results.push({ failureRate, mode, drainMs, p50: percentile(delays, 0.5), p99: percentile(delays, 0.99) });
    await receiver.close();
    await drop();
  }
}

await report(
  'ordering',
  'Ordered versus unordered delivery',
  [
    `${EVENTS} events over ${KEYS} ordering keys at ~200/s, one endpoint (cap 32), backoff base 100 ms / cap 1 s.`,
    '',
    table(
      ['Failure rate', 'Mode', 'Drained in', 'p50 delay', 'p99 delay'],
      results.map((r) => [`${r.failureRate * 100}%`, r.mode, ms(r.drainMs), ms(r.p50), ms(r.p99)]),
    ),
  ].join('\n'),
  results,
);
process.exit(0);
