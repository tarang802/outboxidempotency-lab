import { withTx, type Db } from '../db/pool.js';
import { failpoint, isCrash } from '../failpoints.js';
import { sleep, startLoop, type Loop } from '../loop.js';
import { fanOut, type RelayResult } from './relay.js';

/**
 * A relay driven by logical decoding instead of polling. PostgreSQL streams
 * committed changes through a replication slot; we pick out outbox inserts.
 *
 *   peek changes -> fan out (one transaction) -> advance the slot
 *
 * Only committed transactions are decoded, so a rolled-back order can never
 * produce an event. A crash after the fan-out commit but before the slot
 * advances replays the same changes; fan-out is idempotent (UNIQUE
 * (event_id, endpoint_id)), so the replay adds nothing.
 *
 * Uses the built-in test_decoding plugin and needs wal_level=logical. A slot
 * that stops advancing makes PostgreSQL keep WAL indefinitely: monitor
 * pg_replication_slots (see experiments/wal-slot.ts).
 */

const OUTBOX_INSERT = /^table public\.outbox: INSERT: id\[bigint\]:(\d+)/;

export async function walLevel(db: Db): Promise<string> {
  return (await db.query<{ wal_level: string }>('SHOW wal_level')).rows[0]!.wal_level;
}

export async function ensureSlot(db: Db, slot: string): Promise<void> {
  const exists = await db.query('SELECT 1 FROM pg_replication_slots WHERE slot_name = $1', [slot]);
  if (exists.rowCount === 0) {
    await db.query("SELECT pg_create_logical_replication_slot($1, 'test_decoding')", [slot]);
  }
}

export async function dropSlot(db: Db, slot: string): Promise<void> {
  await db.query('SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1', [slot]);
}

export async function logicalRelayOnce(db: Db, opts: { slot: string; maxChanges?: number }): Promise<RelayResult> {
  const { rows } = await db.query<{ lsn: string; data: string }>(
    `SELECT lsn::text, data FROM pg_logical_slot_peek_changes($1, NULL, $2, 'skip-empty-xacts', '1')`,
    [opts.slot, opts.maxChanges ?? 1_000],
  );
  if (rows.length === 0) return { events: 0, deliveries: 0 };

  const ids: number[] = [];
  for (const r of rows) {
    const m = OUTBOX_INSERT.exec(r.data);
    if (m) ids.push(Number(m[1]));
  }
  const lastLsn = rows[rows.length - 1]!.lsn;

  const deliveries = await withTx(db, async (tx) => {
    const n = await fanOut(tx, ids);
    // Keep published_at meaningful, so the polling relay can run alongside as a safety net.
    if (ids.length > 0) {
      await tx.query('UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[]) AND published_at IS NULL', [ids]);
    }
    return n;
  });
  failpoint('relay.during_fanout');
  await db.query('SELECT pg_replication_slot_advance($1, $2::pg_lsn)', [opts.slot, lastLsn]);
  return { events: ids.length, deliveries };
}

export function startLogicalRelay(
  db: Db,
  opts: { slot: string; pollMs?: number; maxChanges?: number; onError?: (err: unknown) => void },
): Loop {
  return startLoop(async (signal) => {
    while (!signal.aborted) {
      let busy = false;
      try {
        const r = await logicalRelayOnce(db, opts);
        busy = r.events > 0;
      } catch (err) {
        if (!isCrash(err)) opts.onError?.(err);
      }
      if (!busy) await sleep(opts.pollMs ?? 100, signal);
    }
  });
}
