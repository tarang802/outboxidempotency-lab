import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { processNaively } from '../src/consumer/baselines.js';
import { processOnce } from '../src/consumer/processed.js';
import type { Tx } from '../src/db/pool.js';
import { failpoints, isCrash } from '../src/failpoints.js';
import { count, createTestDb, truncateAll, type TestDb } from './helpers/db.js';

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

const effect = (eventId: string) => async (tx: Tx) => {
  await tx.query("INSERT INTO receiver_effects (consumer, event_id) VALUES ('c', $1)", [eventId]);
};
const effects = (eventId: string) => count(db.pool, 'SELECT 1 FROM receiver_effects WHERE event_id = $1', [eventId]);

describe('consumer dedupe (processed_events in the effect transaction)', () => {
  it('applies the effect once and skips redeliveries', async () => {
    const id = randomUUID();
    expect(await processOnce(db.pool, 'c', id, effect(id))).toBe('processed');
    expect(await processOnce(db.pool, 'c', id, effect(id))).toBe('duplicate');
    expect(await effects(id)).toBe(1);
  });

  it('concurrent duplicates: one applies, the others block on the key and skip', async () => {
    const id = randomUUID();
    const outcomes = await Promise.all(Array.from({ length: 20 }, () => processOnce(db.pool, 'c', id, effect(id))));
    expect(outcomes.filter((o) => o === 'processed')).toHaveLength(1);
    expect(await effects(id)).toBe(1);
  });

  it('crash after the effect, before commit: both roll back, the redelivery applies it once', async () => {
    const id = randomUUID();
    failpoints.arm('consumer.after_effect_before_dedupe');
    await expect(processOnce(db.pool, 'c', id, effect(id))).rejects.toSatisfy(isCrash);
    expect(await effects(id)).toBe(0);

    expect(await processOnce(db.pool, 'c', id, effect(id))).toBe('processed');
    expect(await effects(id)).toBe(1);
  });

  it('dedupe is per consumer: two consumers each apply the event once', async () => {
    const id = randomUUID();
    await processOnce(db.pool, 'billing', id, effect(id));
    await processOnce(db.pool, 'shipping', id, effect(id));
    await processOnce(db.pool, 'billing', id, effect(id));
    expect(await effects(id)).toBe(2);
  });

  it('baseline: the naive pattern double-applies after the same crash', async () => {
    const id = randomUUID();
    failpoints.arm('consumer.after_effect_before_dedupe');
    await expect(processNaively(db.pool, 'c', id, effect(id))).rejects.toSatisfy(isCrash);
    await processNaively(db.pool, 'c', id, effect(id));
    expect(await effects(id)).toBe(2);
  });
});
