/**
 * Fair scheduling on versus off: healthy endpoints next to endpoints that hang.
 * Reports how long healthy endpoints wait for their events in each mode.
 */
import { createEndpoint } from '../src/endpoints.js';
import { startReceiver } from '../src/receiver/simulator.js';
import { relayOnce } from '../src/relay/relay.js';
import { startWorker } from '../src/delivery/worker.js';
import { deliveryDelays, freshDb, insertOrders, ms, percentile, report, table, waitUntil } from './lib.js';

const EVENTS = Number(process.env.EVENTS ?? 200);
const HEALTHY = 4;
const SCENARIOS = [
  { dead: 0, fairness: true },
  { dead: 1, fairness: true },
  { dead: 1, fairness: false },
  { dead: 2, fairness: true },
  { dead: 2, fairness: false },
];

const results = [];
for (const s of SCENARIOS) {
  const { db, drop } = await freshDb('fairness');
  const receiver = await startReceiver({ db });
  const healthy: string[] = [];
  for (let i = 0; i < HEALTHY + s.dead; i++) {
    const name = i < HEALTHY ? `healthy${i}` : `dead${i}`;
    const e = await createEndpoint(db, { tenantId: 'default', url: receiver.urlFor(name), eventTypes: ['order.created'], maxConcurrency: 4 });
    receiver.configure(name, { secrets: [e.secret_current], ...(i < HEALTHY ? { latencyMs: [5, 30] as [number, number] } : { hangRate: 1 }) });
    if (i < HEALTHY) healthy.push(e.id);
  }
  await insertOrders(db, EVENTS);
  while ((await relayOnce(db, { batchSize: 1000 })).events > 0);

  const t0 = Date.now();
  const worker = startWorker(db, {
    fairness: s.fairness,
    concurrency: 16,
    pollMs: 10,
    timeoutMs: 2_000,
    breaker: { threshold: 5, cooldownMs: 60_000 },
    backoff: { baseMs: 200, capMs: 2_000 },
  });
  await waitUntil(async () => {
    const { rows } = await db.query<{ n: number }>(
      "SELECT count(*)::int AS n FROM deliveries WHERE endpoint_id = ANY($1::uuid[]) AND status = 'delivered'",
      [healthy],
    );
    return rows[0]!.n === EVENTS * HEALTHY;
  });
  const drainMs = Date.now() - t0;
  await worker.stop();
  const delays = await deliveryDelays(db, healthy);
  results.push({ ...s, drainMs, p50: percentile(delays, 0.5), p99: percentile(delays, 0.99) });
  await receiver.close();
  await drop();
}

await report(
  'fairness',
  'Fair scheduling on versus off',
  [
    `${HEALTHY} healthy endpoints (5-30 ms) plus 0-2 endpoints that never answer (2 s timeout), ${EVENTS} events each, backlog present at start.`,
    'One worker, 16 in flight, per-endpoint cap 4. "Fair" = round-robin claiming + caps + breaker (5 failures, 60 s pause). "Off" = oldest-due-first.',
    'Delays are for healthy endpoints only, measured from the event commit (the backlog is part of it).',
    '',
    table(
      ['Hanging endpoints', 'Scheduling', 'Healthy drained in', 'Healthy p50', 'Healthy p99'],
      results.map((r) => [r.dead, r.fairness ? 'fair' : 'off', ms(r.drainMs), ms(r.p50), ms(r.p99)]),
    ),
  ].join('\n'),
  results,
);
process.exit(0);
