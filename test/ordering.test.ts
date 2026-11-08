import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createEndpoint, type OrderingMode } from '../src/endpoints.js';
import type { Loop } from '../src/loop.js';
import { startReceiver, type Behaviour, type Receiver } from '../src/receiver/simulator.js';
import { relayOnce } from '../src/relay/relay.js';
import { deliverDue, startWorker, type WorkerOptions } from '../src/delivery/worker.js';
import { count, createTestDb, truncateAll, type TestDb } from './helpers/db.js';
import { seedOrders } from './helpers/fixtures.js';
import { waitFor } from './helpers/wait.js';

let db: TestDb;
let receiver: Receiver;
let loops: Loop[] = [];

beforeAll(async () => {
  db = await createTestDb();
  receiver = await startReceiver({ db: db.pool });
});
afterAll(async () => {
  await receiver.close();
  await db.drop();
});
beforeEach(async () => {
  receiver.reset();
  await truncateAll(db.pool);
});
afterEach(async () => {
  await Promise.all(loops.map((l) => l.stop()));
  loops = [];
});

const opts: WorkerOptions = {
  pollMs: 10,
  timeoutMs: 1_000,
  maxAttempts: 100,
  concurrency: 16,
  backoff: { baseMs: 10, capMs: 40 },
  breaker: { threshold: 10_000, cooldownMs: 1_000 },
};

async function endpoint(name: string, mode: OrderingMode, behaviour: Behaviour = {}) {
  const e = await createEndpoint(db.pool, {
    tenantId: 'default',
    url: receiver.urlFor(name),
    eventTypes: ['order.created'],
    orderingMode: mode,
    maxConcurrency: 16,
  });
  receiver.configure(name, { secrets: [e.secret_current], ...behaviour });
  return e;
}

/** event_id -> [ordering_key, position within that key] */
async function eventPositions(): Promise<Map<string, [string, number]>> {
  const { rows } = await db.pool.query<{ event_id: string; ordering_key: string; pos: number }>(
    `SELECT event_id, ordering_key,
            row_number() OVER (PARTITION BY ordering_key ORDER BY id)::int AS pos
     FROM outbox`,
  );
  return new Map(rows.map((r) => [r.event_id, [r.ordering_key, r.pos]]));
}

/** Arrivals that went backwards within their key. */
function inversions(arrivals: string[], pos: Map<string, [string, number]>): number {
  const highest = new Map<string, number>();
  let n = 0;
  for (const id of arrivals) {
    const [key, p] = pos.get(id)!;
    if (p < (highest.get(key) ?? 0)) n += 1;
    highest.set(key, Math.max(highest.get(key) ?? 0, p));
  }
  return n;
}

describe('ordering modes', () => {
  it('ordered: a failing event blocks later events for its key only', async () => {
    const e = await endpoint('ord', 'ordered', { status: 500 });
    await seedOrders(db.pool, 6, { customerId: (i) => (i % 2 === 0 ? 'alice' : 'bob') });
    await relayOnce(db.pool);

    for (let i = 0; i < 5; i++) {
      await deliverDue(db.pool, opts);
      await new Promise((r) => setTimeout(r, 50));
    }
    // Only the head of each key was ever tried.
    expect(new Set(receiver.arrivals('ord')).size).toBe(2);

    receiver.configure('ord', { secrets: [e.secret_current] });
    loops.push(startWorker(db.pool, opts));
    await waitFor(async () => (await count(db.pool, "SELECT 1 FROM deliveries WHERE status = 'delivered'")) === 6);
    expect(inversions(receiver.arrivals('ord'), await eventPositions())).toBe(0);
  });

  it('unordered: later events go past a failing one', async () => {
    await endpoint('unord', 'unordered', { status: 500 });
    await seedOrders(db.pool, 6, { customerId: (i) => (i % 2 === 0 ? 'alice' : 'bob') });
    await relayOnce(db.pool);
    await deliverDue(db.pool, opts);
    expect(new Set(receiver.arrivals('unord')).size).toBe(6);
  });

  it('a dead delivery stops blocking its key', async () => {
    await endpoint('deadhead', 'ordered', { status: 500 });
    await seedOrders(db.pool, 3, { customerId: () => 'carol' });
    await relayOnce(db.pool);
    loops.push(startWorker(db.pool, { ...opts, maxAttempts: 2 }));
    await waitFor(async () => (await count(db.pool, "SELECT 1 FROM deliveries WHERE status = 'dead'")) === 3);
    // Each went dead in turn, oldest first.
    const { rows } = await db.pool.query(
      'SELECT d.outbox_id FROM deliveries d ORDER BY (SELECT max(a.started_at) FROM delivery_attempts a WHERE a.delivery_id = d.id)',
    );
    const ids = rows.map((r) => r.outbox_id);
    expect(ids).toEqual([...ids].sort((a, b) => a - b));
  });

  it('ordered mode keeps per-key order under random failures; unordered does not promise it', async () => {
    await endpoint('o-flaky', 'ordered', { failureRate: 0.3, latencyMs: [0, 15] });
    await endpoint('u-flaky', 'unordered', { failureRate: 0.3, latencyMs: [0, 15] });
    await seedOrders(db.pool, 60, { customerId: (i) => `cus_${i % 4}` });
    await relayOnce(db.pool);
    loops.push(startWorker(db.pool, opts));
    await waitFor(async () => (await count(db.pool, "SELECT 1 FROM deliveries WHERE status = 'delivered'")) === 120, {
      timeoutMs: 40_000,
    });

    const pos = await eventPositions();
    const ordered = inversions(receiver.arrivals('o-flaky'), pos);
    const unordered = inversions(receiver.arrivals('u-flaky'), pos);
    console.log(`per-key inversions: ordered ${ordered}, unordered ${unordered}`);
    expect(ordered).toBe(0);
  });
});
