import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createEndpoint } from '../src/endpoints.js';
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

const base: WorkerOptions = {
  pollMs: 10,
  timeoutMs: 1_000,
  leaseMs: 3_000,
  maxAttempts: 50,
  backoff: { baseMs: 20, capMs: 100 },
  breaker: { threshold: 1_000, cooldownMs: 1_000 },
};

async function endpoint(name: string, behaviour: Behaviour = {}, maxConcurrency = 4) {
  const e = await createEndpoint(db.pool, {
    tenantId: 'default',
    url: receiver.urlFor(name),
    eventTypes: ['order.created'],
    maxConcurrency,
  });
  receiver.configure(name, { secrets: [e.secret_current], ...behaviour });
  return e;
}

function p99(values: number[]): number {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.ceil(sorted.length * 0.99) - 1)] ?? 0;
}

/** p99 of (delivered_at - start) over the given endpoints, in ms. */
async function deliveredP99(endpointIds: string[], startedAt: Date): Promise<number> {
  const { rows } = await db.pool.query<{ ms: number }>(
    `SELECT extract(epoch FROM (delivered_at - $2::timestamptz)) * 1000 AS ms
     FROM deliveries WHERE endpoint_id = ANY($1::uuid[]) AND status = 'delivered'`,
    [endpointIds, startedAt],
  );
  return p99(rows.map((r) => Number(r.ms)));
}

describe('guarantee: a dead endpoint does not delay healthy endpoints beyond the configured bound', () => {
  // Bound: healthy p99 with a hanging endpoint present is at most twice the
  // p99 without it, plus one delivery timeout. Relative, so it holds on slow machines.
  const bound = (baselineMs: number) => 2 * baselineMs + base.timeoutMs!;

  async function scenario(fairness: boolean, withDead: boolean) {
    await truncateAll(db.pool);
    receiver.reset();
    const healthy = [await endpoint('h1', {}, 2), await endpoint('h2', {}, 2), await endpoint('h3', {}, 2)];
    if (withDead) await endpoint('dead', { hangRate: 1 }, 2);
    await seedOrders(db.pool, 60);
    while ((await relayOnce(db.pool, { batchSize: 500 })).events > 0);

    const { rows } = await db.pool.query<{ now: Date }>('SELECT now()');
    const startedAt = rows[0]!.now;
    loops.push(
      startWorker(db.pool, {
        ...base,
        fairness,
        concurrency: 8,
        breaker: { threshold: 3, cooldownMs: 60_000 },
      }),
    );
    const ids = healthy.map((h) => h.id);
    await waitFor(
      async () =>
        (await count(db.pool, "SELECT 1 FROM deliveries WHERE endpoint_id = ANY($1::uuid[]) AND status = 'delivered'", [
          ids,
        ])) === 180,
      { timeoutMs: 50_000, what: 'healthy deliveries' },
    );
    const result = await deliveredP99(ids, startedAt);
    await Promise.all(loops.map((l) => l.stop()));
    loops = [];
    return result;
  }

  it('with fair scheduling, healthy endpoints drain within the bound despite a hanging endpoint', async () => {
    const baseline = await scenario(true, false);
    const fair = await scenario(true, true);
    const fifo = await scenario(false, true);
    console.log(
      `healthy p99 delay: no dead endpoint ${Math.round(baseline)}ms, ` +
        `fair ${Math.round(fair)}ms, oldest-first ${Math.round(fifo)}ms (bound ${Math.round(bound(baseline))}ms)`,
    );
    expect(fair).toBeLessThanOrEqual(bound(baseline));
    // Oldest-first lets the hanging endpoint soak up every worker slot: logged, not asserted.
    expect(fifo).toBeGreaterThan(fair);
  });
});

describe('per-endpoint concurrency cap', () => {
  it('never exceeds max_concurrency across several workers', async () => {
    await endpoint('capped', { latencyMs: 80 }, 3);
    await seedOrders(db.pool, 30);
    await relayOnce(db.pool);
    for (let i = 0; i < 3; i++) loops.push(startWorker(db.pool, { ...base, concurrency: 20 }));
    await waitFor(async () => (await count(db.pool, "SELECT 1 FROM deliveries WHERE status = 'delivered'")) === 30, {
      what: 'capped deliveries',
    });
    expect(receiver.stats('capped').maxInFlight).toBe(3);
  });
});

describe('round-robin claiming', () => {
  it('serves every endpoint early instead of draining the biggest backlog first', async () => {
    const big = await endpoint('big', {}, 1);
    await seedOrders(db.pool, 40); // only "big" exists yet: 40 old deliveries
    await relayOnce(db.pool);
    const small = [await endpoint('s1', {}, 1), await endpoint('s2', {}, 1), await endpoint('s3', {}, 1)];
    await seedOrders(db.pool, 1); // one new event for everyone
    await relayOnce(db.pool);

    // Four claims of one delivery each.
    for (let i = 0; i < 4; i++) await deliverDue(db.pool, { ...base, concurrency: 1 });
    const served = await count(
      db.pool,
      "SELECT DISTINCT endpoint_id FROM deliveries WHERE status = 'delivered' AND endpoint_id = ANY($1::uuid[])",
      [[big.id, ...small.map((s) => s.id)]],
    );
    expect(served).toBe(4);
  });
});

describe('endpoint breaker', () => {
  it('opens after consecutive failures, pauses the endpoint, then probes once', async () => {
    const e = await endpoint('flapping', { status: 500 }, 4);
    await seedOrders(db.pool, 20);
    await relayOnce(db.pool);
    const opts: WorkerOptions = { ...base, concurrency: 4, breaker: { threshold: 3, cooldownMs: 600 } };

    // Fails until the breaker opens.
    for (let i = 0; i < 10; i++) await deliverDue(db.pool, opts);
    const { rows } = await db.pool.query('SELECT consecutive_failures, paused_until FROM endpoints WHERE id = $1', [e.id]);
    expect(rows[0].consecutive_failures).toBeGreaterThanOrEqual(3);
    expect(rows[0].paused_until).not.toBeNull();
    const requestsWhenOpened = receiver.stats('flapping').requests;

    // While open, nothing is sent.
    for (let i = 0; i < 5; i++) expect(await deliverDue(db.pool, opts)).toBe(0);
    expect(receiver.stats('flapping').requests).toBe(requestsWhenOpened);

    // After the cooldown: half-open, exactly one probe.
    await new Promise((r) => setTimeout(r, 700));
    expect(await deliverDue(db.pool, opts)).toBe(1);

    // A successful probe closes the breaker and full concurrency returns.
    receiver.configure('flapping', { secrets: [e.secret_current] });
    await new Promise((r) => setTimeout(r, 700));
    expect(await deliverDue(db.pool, opts)).toBe(1);
    const closed = await db.pool.query('SELECT consecutive_failures, paused_until FROM endpoints WHERE id = $1', [e.id]);
    expect(closed.rows[0]).toEqual({ consecutive_failures: 0, paused_until: null });
    await new Promise((r) => setTimeout(r, 150)); // let backoff elapse
    expect(await deliverDue(db.pool, opts)).toBe(4);
  });
});
