import { withTx, type Db, type Tx } from '../db/pool.js';
import { failpoint, isCrash } from '../failpoints.js';
import { sleep, type Loop, startLoop } from '../loop.js';

export interface RelayOptions {
  batchSize?: number;
  pollMs?: number;
  onError?: (err: unknown) => void;
}

export interface RelayResult {
  events: number;
  deliveries: number;
}

/**
 * Fans out already-claimed outbox rows: one delivery per active endpoint of the
 * same tenant subscribed to the event type. UNIQUE (event_id, endpoint_id)
 * makes a re-run a no-op, which the logical-decoding relay relies on.
 */
export async function fanOut(tx: Tx, outboxIds: number[]): Promise<number> {
  if (outboxIds.length === 0) return 0;
  const res = await tx.query(
    `INSERT INTO deliveries (event_id, outbox_id, endpoint_id, ordering_key)
     SELECT o.event_id, o.id, e.id, o.ordering_key
     FROM outbox o
     JOIN subscriptions s ON s.event_type IN (o.event_type, '*')
     JOIN endpoints e ON e.id = s.endpoint_id AND e.tenant_id = o.tenant_id AND e.status = 'active'
     WHERE o.id = ANY($1::bigint[])
     ORDER BY o.id
     ON CONFLICT (event_id, endpoint_id) DO NOTHING`,
    [outboxIds],
  );
  return res.rowCount ?? 0;
}

/**
 * One relay pass, one transaction:
 *   claim unpublished rows (FOR UPDATE SKIP LOCKED) -> insert deliveries -> mark published
 *
 * Several relays can run at once; SKIP LOCKED hands each a disjoint batch. A
 * crash anywhere before commit rolls back both the deliveries and the
 * published_at stamp, so the batch is claimed again and fanned out exactly once.
 */
export async function relayOnce(db: Db, opts: { batchSize?: number } = {}): Promise<RelayResult> {
  const batchSize = opts.batchSize ?? 100;
  return withTx(db, async (tx) => {
    const { rows } = await tx.query<{ id: number }>(
      `SELECT id FROM outbox
       WHERE published_at IS NULL
       ORDER BY id
       LIMIT $1
       FOR UPDATE SKIP LOCKED`,
      [batchSize],
    );
    if (rows.length === 0) return { events: 0, deliveries: 0 };
    const ids = rows.map((r) => r.id);

    const deliveries = await fanOut(tx, ids);
    failpoint('relay.during_fanout');
    await tx.query('UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])', [ids]);
    return { events: ids.length, deliveries };
  });
}

/** Polls until stopped. Drains back-to-back while batches come back full. */
export function startRelay(db: Db, opts: RelayOptions = {}): Loop {
  const batchSize = opts.batchSize ?? 100;
  const pollMs = opts.pollMs ?? 100;
  return startLoop(async (signal) => {
    while (!signal.aborted) {
      let full = false;
      try {
        const r = await relayOnce(db, { batchSize });
        full = r.events === batchSize;
      } catch (err) {
        if (!isCrash(err)) opts.onError?.(err);
      }
      if (!full) await sleep(pollMs, signal);
    }
  });
}
