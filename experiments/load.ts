/**
 * 10,000 events against receivers with set failure rates.
 * Reports delivery success, attempts per event, duplicates, time to drain and
 * p99 delivery delay. EVENTS and FAILURE_RATES override the defaults.
 */
import { createEndpoint } from '../src/endpoints.js';
import type { Loop } from '../src/loop.js';
import { startRelay } from '../src/relay/relay.js';
import { startWorker } from '../src/delivery/worker.js';
import { deliveryDelays, freshDb, spawnReceiver, insertOrders, ms, percentile, report, table, unsettled, waitUntil } from './lib.js';

const EVENTS = Number(process.env.EVENTS ?? 10_000);
const RATES = (process.env.FAILURE_RATES ?? '0,0.1,0.3').split(',').map(Number);
const PRODUCE_PER_SEC = Number(process.env.PRODUCE_PER_SEC ?? 100);

interface Result {
  failureRate: number;
  events: number;
  delivered: number;
  dead: number;
  successRate: number;
  attemptsPerEvent: number;
  duplicates: number;
  drainMs: number;
  p50DelayMs: number;
  p99DelayMs: number;
}

async function run(failureRate: number): Promise<Result> {
  const { db, url, drop } = await freshDb('load');
  const receiver = await spawnReceiver(url);
  try {
    const e = await createEndpoint(db, {
      tenantId: 'default',
      url: receiver.urlFor('load'),
      eventTypes: ['order.created'],
      maxConcurrency: 64,
    });
    // Failures before the work (plain retries) and a tenth as many after it
    // (the reply is lost, so the retry is a duplicate).
    await receiver.configure('load', {
      secrets: [e.secret_current],
      failureRate,
      failAfterEffectRate: failureRate / 10,
      latencyMs: [1, 20],
    });

    const loops: Loop[] = [startRelay(db, { pollMs: 50, batchSize: 500 }), startRelay(db, { pollMs: 50, batchSize: 500 })];
    for (let i = 0; i < 4; i++) {
      loops.push(
        startWorker(db, {
          concurrency: 32,
          pollMs: 25,
          timeoutMs: 5_000,
          maxAttempts: 20,
          backoff: { baseMs: 100, capMs: 2_000 },
        }),
      );
    }

    const started = Date.now();
    const batch = Math.max(1, Math.round(PRODUCE_PER_SEC / 10));
    for (let produced = 0; produced < EVENTS; produced += batch) {
      const tick = Date.now();
      await insertOrders(db, Math.min(batch, EVENTS - produced));
      await new Promise((r) => setTimeout(r, Math.max(0, 100 - (Date.now() - tick))));
    }
    await waitUntil(async () => (await unsettled(db)) === 0);
    const drainMs = Date.now() - started;
    await Promise.all(loops.map((l) => l.stop()));

    const { rows } = await db.query<{ delivered: number; dead: number; attempts: number }>(
      `SELECT count(*) FILTER (WHERE status = 'delivered')::int AS delivered,
              count(*) FILTER (WHERE status = 'dead')::int AS dead,
              sum(attempt_count)::int AS attempts
       FROM deliveries`,
    );
    const delays = await deliveryDelays(db);
    const r = rows[0]!;
    return {
      failureRate,
      events: EVENTS,
      delivered: r.delivered,
      dead: r.dead,
      successRate: r.delivered / EVENTS,
      attemptsPerEvent: r.attempts / EVENTS,
      duplicates: (await receiver.stats('load')).duplicateDeliveries,
      drainMs,
      p50DelayMs: percentile(delays, 0.5),
      p99DelayMs: percentile(delays, 0.99),
    };
  } finally {
    await receiver.close();
    await drop();
  }
}

const results: Result[] = [];
for (const rate of RATES) {
  console.log(`running ${EVENTS} events at failure rate ${rate}...`);
  results.push(await run(rate));
}

await report(
  'load',
  `${EVENTS.toLocaleString('en')} events`,
  [
    `${EVENTS} events produced at ~${PRODUCE_PER_SEC}/s, one endpoint, 2 relays, 4 workers x 32 in flight.`,
    'Delay is measured from the order commit to the recorded 2xx.',
    'Receiver fails before the work at the given rate and after the work at a tenth of it (those retries are duplicates).',
    'Backoff: full jitter, base 100 ms, cap 2 s, 20 attempts.',
    '',
    table(
      ['Failure rate', 'Delivered', 'Dead', 'Success', 'Attempts / event', 'Duplicates', 'Time to drain', 'p50 delay', 'p99 delay'],
      results.map((r) => [
        `${r.failureRate * 100}%`,
        r.delivered,
        r.dead,
        `${(r.successRate * 100).toFixed(2)}%`,
        r.attemptsPerEvent.toFixed(3),
        r.duplicates,
        ms(r.drainMs),
        ms(r.p50DelayMs),
        ms(r.p99DelayMs),
      ]),
    ),
  ].join('\n'),
  results,
);
process.exit(0);
