import { withTx, type Db, type Tx } from '../db/pool.js';
import { failpoint } from '../failpoints.js';

export type ProcessOutcome = 'processed' | 'duplicate';

/**
 * Applies `effect` at most once per (consumer, eventId).
 *
 * The processed_events row and the effect share one transaction:
 * - a duplicate delivery hits the primary key and is skipped (answer 2xx)
 * - a concurrent duplicate blocks on that key until the first commits, then skips
 * - a crash after the effect but before commit rolls back both, so the
 *   redelivery applies the effect again, exactly once in total
 *
 * Only effects inside this database are covered. A side effect elsewhere
 * (an email, a call to another API) needs its own idempotency key.
 */
export async function processOnce(
  db: Db,
  consumer: string,
  eventId: string,
  effect: (tx: Tx) => Promise<void>,
): Promise<ProcessOutcome> {
  return withTx(db, async (tx) => {
    const res = await tx.query(
      `INSERT INTO processed_events (consumer, event_id) VALUES ($1, $2)
       ON CONFLICT (consumer, event_id) DO NOTHING`,
      [consumer, eventId],
    );
    if (res.rowCount === 0) return 'duplicate';
    await effect(tx);
    failpoint('consumer.after_effect_before_dedupe');
    return 'processed';
  });
}
