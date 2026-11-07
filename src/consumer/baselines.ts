import { withTx, type Db, type Tx } from '../db/pool.js';
import { failpoint } from '../failpoints.js';
import type { ProcessOutcome } from './processed.js';

/**
 * The common broken pattern, kept only so the crash matrix can show what it
 * costs: check, apply the effect, then record the event in a separate
 * transaction. A crash between the two commits leaves the effect applied and
 * no dedupe record, so the redelivery applies it again.
 */
export async function processNaively(
  db: Db,
  consumer: string,
  eventId: string,
  effect: (tx: Tx) => Promise<void>,
): Promise<ProcessOutcome> {
  const seen = await db.query('SELECT 1 FROM processed_events WHERE consumer = $1 AND event_id = $2', [
    consumer,
    eventId,
  ]);
  if (seen.rowCount) return 'duplicate';
  await withTx(db, effect);
  failpoint('consumer.after_effect_before_dedupe');
  await db.query(
    'INSERT INTO processed_events (consumer, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING',
    [consumer, eventId],
  );
  return 'processed';
}
