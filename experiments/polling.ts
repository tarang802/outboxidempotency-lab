/**
 * Polling interval versus delivery latency and cost. Events arrive at a steady
 * low rate; for each interval we measure delivery delay, CPU time spent by the
 * relay and workers, and transactions committed in PostgreSQL.
 */
import { createEndpoint } from '../src/endpoints.js';
import { startReceiver } from '../src/receiver/simulator.js';
import { startRelay } from '../src/relay/relay.js';
import { startWorker } from '../src/delivery/worker.js';
import { deliveryDelays, freshDb, insertOrders, ms, percentile, report, table, unsettled, waitUntil } from './lib.js';

const INTERVALS = (process.env.INTERVALS ?? '10,50,200,1000').split(',').map(Number);
const EVENTS = Number(process.env.EVENTS ?? 300);
const RATE = Number(process.env.RATE ?? 20); // events per second

const results = [];
for (const pollMs of INTERVALS) {
  const { db, drop } = await freshDb('polling');
  const receiver = await startReceiver({ db });
  const e = await createEndpoint(db, { tenantId: 'default', url: receiver.urlFor('p'), eventTypes: ['order.created'], maxConcurrency: 16 });
  receiver.configure('p', { secrets: [e.secret_current] });

  const xacts = async () =>
    (await db.query<{ n: number }>('SELECT xact_commit::bigint AS n FROM pg_stat_database WHERE datname = current_database()')).rows[0]!.n;
  const relay = startRelay(db, { pollMs });
  const worker = startWorker(db, { pollMs, concurrency: 16 });

  const cpu0 = process.cpuUsage();
  const x0 = await xacts();
  const t0 = Date.now();
  for (let i = 0; i < EVENTS; i++) {
    await insertOrders(db, 1);
    await new Promise((r) => setTimeout(r, 1000 / RATE));
  }
  await waitUntil(async () => (await unsettled(db)) === 0);
  const elapsed = Date.now() - t0;
  await Promise.all([relay.stop(), worker.stop()]);
  const cpu = process.cpuUsage(cpu0);
  const commits = (await xacts()) - x0;
  const delays = await deliveryDelays(db);
  results.push({
    pollMs,
    p50: percentile(delays, 0.5),
    p99: percentile(delays, 0.99),
    cpuMsPerSec: (cpu.user + cpu.system) / 1000 / (elapsed / 1000),
    commitsPerSec: commits / (elapsed / 1000),
  });
  await receiver.close();
  await drop();
}

await report(
  'polling',
  'Polling interval versus latency and cost',
  [
    `${EVENTS} events at ${RATE}/s, one relay and one worker polling at the given interval.`,
    'CPU is for the whole process (producer, relay, worker, receiver); commits are every transaction in the database, polling included.',
    '',
    table(
      ['Poll interval', 'p50 delay', 'p99 delay', 'CPU ms / s', 'Commits / s'],
      results.map((r) => [ms(r.pollMs), ms(r.p50), ms(r.p99), r.cpuMsPerSec.toFixed(0), r.commitsPerSec.toFixed(0)]),
    ),
  ].join('\n'),
  results,
);
process.exit(0);
