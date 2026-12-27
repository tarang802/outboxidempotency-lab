import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createOrder } from '../src/api/orders.js';
import { withTx } from '../src/db/pool.js';
import { createEndpoint } from '../src/endpoints.js';
import { failpoint, failpoints, isCrash } from '../src/failpoints.js';
import { dropSlot, ensureSlot, logicalRelayOnce, walLevel } from '../src/relay/logical.js';
import { count, createTestDb, truncateAll, type TestDb } from './helpers/db.js';
import { seedOrders } from './helpers/fixtures.js';

let db: TestDb;
let slot: string;
let logical = false;

beforeAll(async () => {
  db = await createTestDb();
  slot = db.name; // lab_t_*: cleaned up by global setup if a run is interrupted
  logical = (await walLevel(db.pool)) === 'logical';
  if (logical) await ensureSlot(db.pool, slot);
});
afterAll(async () => {
  if (logical) await dropSlot(db.pool, slot);
  await db.drop();
});
beforeEach(async (ctx) => {
  if (!logical) ctx.skip();
  failpoints.reset();
  await truncateAll(db.pool);
  // Consume whatever the truncate produced.
  while ((await logicalRelayOnce(db.pool, { slot })).events > 0);
  await createEndpoint(db.pool, { tenantId: 'default', url: 'http://a.invalid', eventTypes: ['order.created'] });
  await createEndpoint(db.pool, { tenantId: 'default', url: 'http://b.invalid', eventTypes: ['order.created'] });
});

async function drain() {
  let total = { events: 0, deliveries: 0 };
  for (;;) {
    const r = await logicalRelayOnce(db.pool, { slot, maxChanges: 50 });
    if (r.events === 0 && (await db.pool.query('SELECT 1 FROM pg_logical_slot_peek_changes($1, NULL, 1)', [slot])).rowCount === 0) break;
    total = { events: total.events + r.events, deliveries: total.deliveries + r.deliveries };
  }
  return total;
}

describe('logical-decoding relay', () => {
  it('fans out committed outbox inserts and advances the slot', async () => {
    await seedOrders(db.pool, 10);
    expect(await drain()).toEqual({ events: 10, deliveries: 20 });
    expect(await count(db.pool, 'SELECT 1 FROM outbox WHERE published_at IS NULL')).toBe(0);
    expect(await drain()).toEqual({ events: 0, deliveries: 0 });
  });

  it('never sees events from rolled-back transactions', async () => {
    failpoints.arm('api.before_commit', { times: 5 });
    for (let i = 0; i < 8; i++) {
      await withTx(db.pool, async (tx) => {
        await createOrder(tx, 'default', { customer_id: `c${i}`, amount_minor: 1, currency: 'INR' });
        failpoint('api.before_commit');
      }).catch((err) => {
        if (!isCrash(err)) throw err;
      });
    }
    expect(await drain()).toEqual({ events: 3, deliveries: 6 });
  });

  it('a crash after fan-out but before the slot advances replays without duplicates', async () => {
    await seedOrders(db.pool, 6);
    failpoints.arm('relay.during_fanout');
    await expect(logicalRelayOnce(db.pool, { slot })).rejects.toSatisfy(isCrash);
    expect(await count(db.pool, 'SELECT 1 FROM deliveries')).toBe(12);

    const replay = await drain();
    expect(replay.events).toBe(6); // the same changes, decoded again
    expect(replay.deliveries).toBe(0); // and fan-out added nothing
    expect(await count(db.pool, 'SELECT 1 FROM deliveries')).toBe(12);
  });
});
