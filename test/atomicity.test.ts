import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import fc from 'fast-check';
import { createOrder } from '../src/api/orders.js';
import { withTx } from '../src/db/pool.js';
import { failpoint, failpoints, isCrash } from '../src/failpoints.js';
import { count, createTestDb, truncateAll, type TestDb } from './helpers/db.js';
import { startApi, postJson, type RunningApi } from './helpers/api.js';

let db: TestDb;
let api: RunningApi;

beforeAll(async () => {
  db = await createTestDb();
  api = await startApi(db.pool);
});
afterAll(async () => {
  await api.close();
  await db.drop();
});
beforeEach(async () => {
  failpoints.reset();
  await truncateAll(db.pool);
});

const order = { customer_id: 'cus_1', amount_minor: 1999, currency: 'INR' };

describe('guarantee: an order and its event commit together or not at all', () => {
  it('a committed order has exactly one order.created event with the same payload', async () => {
    const res = await postJson(`${api.url}/v1/orders`, order);
    expect(res.status).toBe(201);
    const created = JSON.parse(res.text);

    const { rows } = await db.pool.query('SELECT * FROM outbox');
    expect(rows).toHaveLength(1);
    expect(rows[0].event_type).toBe('order.created');
    expect(rows[0].aggregate_id).toBe(created.id);
    expect(rows[0].payload).toEqual(created);
    expect(rows[0].published_at).toBeNull();
  });

  it('a crash after both inserts but before commit leaves neither', async () => {
    failpoints.arm('api.before_commit');
    await expect(
      withTx(db.pool, async (tx) => {
        await createOrder(tx, 'default', order);
        failpoint('api.before_commit');
      }),
    ).rejects.toSatisfy(isCrash);

    expect(await count(db.pool, 'SELECT 1 FROM orders')).toBe(0);
    expect(await count(db.pool, 'SELECT 1 FROM outbox')).toBe(0);
  });

  it('property: for any interleaving of commits and crashes, orders = events, one to one', async () => {
    await fc.assert(
      fc.asyncProperty(fc.array(fc.boolean(), { minLength: 1, maxLength: 25 }), async (crashes) => {
        await truncateAll(db.pool);
        for (const crash of crashes) {
          if (crash) failpoints.arm('api.before_commit');
          await withTx(db.pool, async (tx) => {
            await createOrder(tx, 'default', order);
            failpoint('api.before_commit');
          }).catch((err) => {
            if (!isCrash(err)) throw err;
          });
        }
        const committed = crashes.filter((c) => !c).length;
        const orphans = await count(
          db.pool,
          `SELECT 1 FROM orders o FULL JOIN outbox e ON e.aggregate_id = o.id::text WHERE o.id IS NULL OR e.id IS NULL`,
        );
        expect(await count(db.pool, 'SELECT 1 FROM orders')).toBe(committed);
        expect(await count(db.pool, 'SELECT 1 FROM outbox')).toBe(committed);
        expect(orphans).toBe(0);
      }),
      { numRuns: 30 },
    );
  });

  it('invalid requests write nothing', async () => {
    const res = await postJson(`${api.url}/v1/orders`, { ...order, amount_minor: -5 });
    expect(res.status).toBe(400);
    expect(await count(db.pool, 'SELECT 1 FROM orders')).toBe(0);
    expect(await count(db.pool, 'SELECT 1 FROM outbox')).toBe(0);
  });
});
