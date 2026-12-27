import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createEndpoint } from '../src/endpoints.js';
import { failpoints } from '../src/failpoints.js';
import type { Loop } from '../src/loop.js';
import { startReceiver, type Behaviour, type Receiver } from '../src/receiver/simulator.js';
import { relayOnce, startRelay } from '../src/relay/relay.js';
import { deliverDue, startWorker, type WorkerOptions } from '../src/delivery/worker.js';
import { count, createTestDb, truncateAll, type TestDb } from './helpers/db.js';
import { seedOrders } from './helpers/fixtures.js';
import { waitFor } from './helpers/wait.js';

let db: TestDb;
let receiver: Receiver;
let loops: Loop[] = [];

const fast: WorkerOptions = {
  pollMs: 10,
  // Wide margin: a cold pool (SCRAM auth on fresh connections) can stall the first requests.
  timeoutMs: 3_000,
  leaseMs: 4_000,
  maxAttempts: 6,
  backoff: { baseMs: 10, capMs: 40 },
  // Breaker behaviour has its own tests; keep it out of the way here.
  breaker: { threshold: 1_000, cooldownMs: 1_000 },
};

beforeAll(async () => {
  db = await createTestDb();
  receiver = await startReceiver({ db: db.pool });
});
afterAll(async () => {
  await receiver.close();
  await db.drop();
});
beforeEach(async () => {
  failpoints.reset();
  receiver.reset();
  await truncateAll(db.pool);
});
afterEach(async () => {
  await Promise.all(loops.map((l) => l.stop()));
  loops = [];
});

async function endpoint(name: string, behaviour: Behaviour = {}, extra: { maxConcurrency?: number } = {}) {
  const e = await createEndpoint(db.pool, {
    tenantId: 'default',
    url: receiver.urlFor(name),
    eventTypes: ['order.created'],
    ...extra,
  });
  receiver.configure(name, { secrets: [e.secret_current], ...behaviour });
  return e;
}

function run(worker: WorkerOptions = fast, workers = 1) {
  loops.push(startRelay(db.pool, { pollMs: 10 }));
  for (let i = 0; i < workers; i++) loops.push(startWorker(db.pool, worker));
}

const unfinished = () => count(db.pool, "SELECT 1 FROM deliveries WHERE status IN ('pending', 'failed')");
const settled = async () => (await count(db.pool, 'SELECT 1 FROM outbox WHERE published_at IS NULL')) === 0 && (await unfinished()) === 0;

async function attemptsFor(endpointId: string) {
  const { rows } = await db.pool.query(
    `SELECT a.* FROM delivery_attempts a JOIN deliveries d ON d.id = a.delivery_id
     WHERE d.endpoint_id = $1 ORDER BY a.delivery_id, a.attempt_no`,
    [endpointId],
  );
  return rows;
}

describe('delivery basics', () => {
  it('delivers signed requests to a healthy endpoint and records one attempt each', async () => {
    const e = await endpoint('healthy');
    await seedOrders(db.pool, 20);
    run();
    await waitFor(settled, { what: 'all deliveries settled' });

    expect(await count(db.pool, "SELECT 1 FROM deliveries WHERE status = 'delivered'")).toBe(20);
    const s = receiver.stats('healthy');
    expect(s.rejectedSignatures).toBe(0);
    expect(s.acceptedEvents).toBe(20);
    const attempts = await attemptsFor(e.id);
    expect(attempts).toHaveLength(20);
    expect(attempts.every((a) => a.http_status === 200 && a.duration_ms !== null && a.error === null)).toBe(true);
  });

  it('sends the event envelope with X-Event-Id matching the body id', async () => {
    await endpoint('shape');
    await seedOrders(db.pool, 1);
    await relayOnce(db.pool);
    await deliverDue(db.pool, fast);
    const { rows } = await db.pool.query('SELECT event_id FROM outbox');
    expect(receiver.arrivals('shape')).toEqual([rows[0].event_id]);
  });

  it('retries a flaky endpoint with backoff until it succeeds', async () => {
    const e = await endpoint('flaky', { failureRate: 0.5 });
    await seedOrders(db.pool, 30);
    run({ ...fast, maxAttempts: 30 });
    await waitFor(settled, { what: 'flaky deliveries settled' });

    expect(await count(db.pool, "SELECT 1 FROM deliveries WHERE status = 'delivered'")).toBe(30);
    const attempts = await attemptsFor(e.id);
    expect(attempts.length).toBeGreaterThan(30);
    expect(attempts.filter((a) => a.http_status === 500).every((a) => a.error === 'HTTP 500')).toBe(true);
    // attempt_count agrees with the attempt log
    const { rows } = await db.pool.query(
      `SELECT d.attempt_count, (SELECT count(*) FROM delivery_attempts a WHERE a.delivery_id = d.id)::int AS logged
       FROM deliveries d`,
    );
    expect(rows.every((r) => r.attempt_count === r.logged)).toBe(true);
  });
});

describe('only 2xx is success', () => {
  for (const [status, error] of [
    [301, 'redirect 301 not followed'],
    [302, 'redirect 302 not followed'],
    [410, 'HTTP 410'],
    [503, 'HTTP 503'],
  ] as const) {
    it(`${status} is a failure`, async () => {
      await endpoint(`status-${status}`, { status });
      await seedOrders(db.pool, 1);
      await relayOnce(db.pool);
      await deliverDue(db.pool, fast);
      const { rows } = await db.pool.query('SELECT status, last_error FROM deliveries');
      expect(rows[0]).toEqual({ status: 'failed', last_error: error });
    });
  }

  it('a hanging endpoint is a timeout', async () => {
    await endpoint('hang', { hangRate: 1 });
    await seedOrders(db.pool, 1);
    await relayOnce(db.pool);
    await deliverDue(db.pool, { ...fast, timeoutMs: 200 });
    const { rows } = await db.pool.query('SELECT last_error FROM deliveries');
    expect(rows[0].last_error).toBe('timeout after 200ms');
  });

  it('a slow-closing endpoint (headers fast, body late) is a timeout', async () => {
    await endpoint('slowclose', { slowCloseMs: 1_000 });
    await seedOrders(db.pool, 1);
    await relayOnce(db.pool);
    await deliverDue(db.pool, { ...fast, timeoutMs: 200 });
    const { rows } = await db.pool.query('SELECT status, last_error FROM deliveries');
    expect(rows[0]).toEqual({ status: 'failed', last_error: 'timeout after 200ms' });
  });

  it('a refused connection is a failure', async () => {
    await createEndpoint(db.pool, { tenantId: 'default', url: 'http://127.0.0.1:1/hook', eventTypes: ['order.created'] });
    await seedOrders(db.pool, 1);
    await relayOnce(db.pool);
    await deliverDue(db.pool, fast);
    const { rows } = await db.pool.query('SELECT last_error FROM deliveries');
    expect(rows[0].last_error).toMatch(/^connection error/);
  });
});

describe('dead letters', () => {
  it('goes dead after the maximum attempts, with every attempt recorded', async () => {
    const e = await endpoint('down', { status: 503 });
    await seedOrders(db.pool, 3);
    run({ ...fast, maxAttempts: 4 });
    await waitFor(settled, { what: 'deliveries dead' });

    const { rows } = await db.pool.query('SELECT status, attempt_count, last_error FROM deliveries');
    expect(rows).toHaveLength(3);
    expect(rows.every((r) => r.status === 'dead' && r.attempt_count === 4 && r.last_error === 'HTTP 503')).toBe(true);
    const attempts = await attemptsFor(e.id);
    expect(attempts).toHaveLength(12);
    expect(attempts.map((a) => a.attempt_no)).toEqual([1, 2, 3, 4, 1, 2, 3, 4, 1, 2, 3, 4]);
  });

  it('goes dead after the maximum age even with attempts left', async () => {
    await endpoint('old', { status: 500 });
    await seedOrders(db.pool, 1);
    run({ ...fast, maxAttempts: 1_000, maxAgeMs: 300, backoff: { baseMs: 20, capMs: 50 } });
    await waitFor(settled, { what: 'delivery dead by age' });

    const { rows } = await db.pool.query('SELECT status, attempt_count FROM deliveries');
    expect(rows[0].status).toBe('dead');
    expect(rows[0].attempt_count).toBeLessThan(1_000);
  });
});

describe('guarantee: every event is delivered at least once or reaches dead with a full attempt record', () => {
  it('holds across healthy, flaky, slow, hanging and dead endpoints', async () => {
    await endpoint('g-healthy');
    await endpoint('g-flaky', { failureRate: 0.4, failAfterEffectRate: 0.1 });
    await endpoint('g-slow', { latencyMs: [5, 60] });
    await endpoint('g-hang', { hangRate: 0.3 });
    await endpoint('g-dead', { status: 500 });
    await seedOrders(db.pool, 40);
    run({ ...fast, timeoutMs: 150, leaseMs: 1_000, maxAttempts: 8, concurrency: 32 }, 2);
    await waitFor(settled, { timeoutMs: 45_000, what: 'mixed endpoints settled' });

    const events = await count(db.pool, 'SELECT 1 FROM outbox');
    expect(await count(db.pool, 'SELECT 1 FROM deliveries')).toBe(events * 5);
    expect(await count(db.pool, "SELECT 1 FROM deliveries WHERE status NOT IN ('delivered', 'dead')")).toBe(0);

    // Full record: one attempt row per attempt, each with an outcome, numbered 1..n.
    const gaps = await count(
      db.pool,
      `SELECT d.id FROM deliveries d
       LEFT JOIN delivery_attempts a ON a.delivery_id = d.id
       GROUP BY d.id, d.attempt_count
       HAVING count(a.id) <> d.attempt_count OR max(a.attempt_no) <> d.attempt_count`,
    );
    expect(gaps).toBe(0);
    expect(
      await count(db.pool, 'SELECT 1 FROM delivery_attempts WHERE http_status IS NULL AND error IS NULL'),
    ).toBe(0);
    // Dead deliveries exist only for the dead endpoint; nothing healthy was lost.
    expect(await count(db.pool, "SELECT 1 FROM deliveries WHERE status = 'delivered'")).toBeGreaterThanOrEqual(events * 3);
    // Duplicates were turned away by the receiver's dedupe.
    expect(await count(db.pool, 'SELECT consumer, event_id FROM receiver_effects GROUP BY 1, 2 HAVING count(*) > 1')).toBe(0);
  });
});

describe('guarantee: duplicate deliveries carry the same event ID', () => {
  it('a worker crash after the endpoint answered causes a resend with the same X-Event-Id', async () => {
    const e = await endpoint('dup');
    await seedOrders(db.pool, 10);
    failpoints.arm('delivery.after_response_before_record', { times: 4 });
    run({ ...fast, timeoutMs: 1_500, leaseMs: 2_000 });
    await waitFor(settled, { what: 'deliveries settled after crashes' });

    const s = receiver.stats('dup');
    // Four crashes cause four duplicates. At-least-once allows more (a slow host
    // can time out a request the endpoint did answer), but each must be deduped.
    expect(s.duplicateDeliveries).toBeGreaterThanOrEqual(4);
    expect(s.dedupedSkips).toBe(s.duplicateDeliveries);
    const arrivals = receiver.arrivals('dup');
    expect(arrivals).toHaveLength(10 + s.duplicateDeliveries);
    expect(new Set(arrivals).size).toBe(10);
    // Every arrival's id is a real event id: duplicates are the same event, not new ones.
    const { rows } = await db.pool.query('SELECT event_id FROM outbox');
    const ids = new Set(rows.map((r) => r.event_id));
    expect(arrivals.every((a) => ids.has(a))).toBe(true);
    // The receiver applied each effect once.
    expect(await count(db.pool, 'SELECT 1 FROM receiver_effects')).toBe(10);
    // The attempt log shows the lost attempts.
    const attempts = await attemptsFor(e.id);
    expect(attempts.length).toBeGreaterThanOrEqual(arrivals.length);
    const lost = attempts.filter((a) => a.error === 'worker lost before recording the result');
    expect(lost.length).toBeGreaterThanOrEqual(4);
  });
});
