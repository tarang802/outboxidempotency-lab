import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createEndpoint } from '../src/endpoints.js';
import { failpoints, isCrash } from '../src/failpoints.js';
import { relayOnce, startRelay } from '../src/relay/relay.js';
import { count, createTestDb, truncateAll, type TestDb } from './helpers/db.js';
import { seedOrders } from './helpers/fixtures.js';

let db: TestDb;

beforeAll(async () => {
  db = await createTestDb();
});
afterAll(async () => {
  await db.drop();
});
beforeEach(async () => {
  failpoints.reset();
  await truncateAll(db.pool);
});

async function threeEndpoints() {
  await createEndpoint(db.pool, { tenantId: 'default', url: 'http://a.invalid', eventTypes: ['order.created'] });
  await createEndpoint(db.pool, { tenantId: 'default', url: 'http://b.invalid', eventTypes: ['*'] });
  await createEndpoint(db.pool, { tenantId: 'default', url: 'http://c.invalid', eventTypes: ['order.created'] });
  // Not subscribed, other tenant, disabled: none of these may receive deliveries.
  await createEndpoint(db.pool, { tenantId: 'default', url: 'http://d.invalid', eventTypes: ['refund.created'] });
  await createEndpoint(db.pool, { tenantId: 'other', url: 'http://e.invalid', eventTypes: ['order.created'] });
  const off = await createEndpoint(db.pool, { tenantId: 'default', url: 'http://f.invalid', eventTypes: ['*'] });
  await db.pool.query("UPDATE endpoints SET status = 'disabled' WHERE id = $1", [off.id]);
}

describe('relay fan-out', () => {
  it('creates one delivery per subscribed active endpoint of the tenant and marks the event published', async () => {
    await threeEndpoints();
    await seedOrders(db.pool, 5);

    const r = await relayOnce(db.pool);
    expect(r).toEqual({ events: 5, deliveries: 15 });
    expect(await count(db.pool, 'SELECT 1 FROM outbox WHERE published_at IS NULL')).toBe(0);
    expect(
      await count(db.pool, 'SELECT event_id FROM deliveries GROUP BY event_id HAVING count(*) = 3'),
    ).toBe(5);
    expect(await relayOnce(db.pool)).toEqual({ events: 0, deliveries: 0 });
  });

  it('is atomic: a crash mid fan-out leaves no deliveries and the event unpublished, then re-runs exactly once', async () => {
    await threeEndpoints();
    await seedOrders(db.pool, 4);

    failpoints.arm('relay.during_fanout');
    await expect(relayOnce(db.pool)).rejects.toSatisfy(isCrash);
    expect(await count(db.pool, 'SELECT 1 FROM deliveries')).toBe(0);
    expect(await count(db.pool, 'SELECT 1 FROM outbox WHERE published_at IS NULL')).toBe(4);

    expect(await relayOnce(db.pool)).toEqual({ events: 4, deliveries: 12 });
    expect(await count(db.pool, 'SELECT 1 FROM deliveries')).toBe(12);
  });

  it('events with no subscriber are still marked published', async () => {
    await seedOrders(db.pool, 3);
    expect(await relayOnce(db.pool)).toEqual({ events: 3, deliveries: 0 });
    expect(await count(db.pool, 'SELECT 1 FROM outbox WHERE published_at IS NULL')).toBe(0);
  });

  it('concurrent relays with SKIP LOCKED split the work without duplicates or gaps', async () => {
    await threeEndpoints();
    await seedOrders(db.pool, 300);

    const relays = Array.from({ length: 6 }, () => startRelay(db.pool, { batchSize: 7, pollMs: 5 }));
    const deadline = Date.now() + 20_000;
    while ((await count(db.pool, 'SELECT 1 FROM outbox WHERE published_at IS NULL')) > 0) {
      if (Date.now() > deadline) throw new Error('relays did not drain the outbox');
      await new Promise((r) => setTimeout(r, 20));
    }
    await Promise.all(relays.map((r) => r.stop()));

    expect(await count(db.pool, 'SELECT 1 FROM deliveries')).toBe(900);
    expect(
      await count(db.pool, 'SELECT 1 FROM deliveries GROUP BY event_id, endpoint_id HAVING count(*) > 1'),
    ).toBe(0);
  });

  it('a relay keeps going after random crashes and still fans out every event exactly once', async () => {
    await threeEndpoints();
    await seedOrders(db.pool, 100);
    // 50 batches: enough chances that a run with no crash is about 1 in 50 million.
    failpoints.arm('relay.during_fanout', { times: Infinity, probability: 0.3 });

    const relay = startRelay(db.pool, { batchSize: 2, pollMs: 1 });
    const deadline = Date.now() + 20_000;
    while ((await count(db.pool, 'SELECT 1 FROM outbox WHERE published_at IS NULL')) > 0) {
      if (Date.now() > deadline) throw new Error('relay did not drain the outbox');
      await new Promise((r) => setTimeout(r, 10));
    }
    await relay.stop();

    expect(failpoints.hits('relay.during_fanout')).toBeGreaterThan(0);
    expect(await count(db.pool, 'SELECT 1 FROM deliveries')).toBe(300);
  });
});
