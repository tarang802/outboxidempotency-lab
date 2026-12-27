/**
 * WAL retained versus time with a stalled replication slot. The logical relay
 * stops advancing its slot while orders keep coming; PostgreSQL must keep all
 * WAL since the slot's restart_lsn. Then the relay catches up and the retained
 * WAL becomes reclaimable.
 */
import { startLogicalRelay, ensureSlot, dropSlot, walLevel } from '../src/relay/logical.js';
import { freshDb, insertOrders, report, table, waitUntil } from './lib.js';

const STALL_SECONDS = Number(process.env.STALL_SECONDS ?? 30);
const ORDERS_PER_SEC = Number(process.env.ORDERS_PER_SEC ?? 200);

const { db, drop } = await freshDb('wal');
if ((await walLevel(db)) !== 'logical') {
  console.error('wal_level must be logical (docker compose sets it)');
  await drop();
  process.exit(1);
}
const slot = `lab_exp_wal_${Date.now().toString(36)}`;
await ensureSlot(db, slot);

const retained = async () =>
  (
    await db.query<{ bytes: number }>(
      `SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint AS bytes FROM pg_replication_slots WHERE slot_name = $1`,
      [slot],
    )
  ).rows[0]!.bytes;

const samples: { t: number; phase: string; retainedMb: number; unpublished: number }[] = [];
const unpublished = async () =>
  (await db.query<{ n: number }>('SELECT count(*)::int AS n FROM outbox WHERE published_at IS NULL')).rows[0]!.n;
const sample = async (t0: number, phase: string) =>
  samples.push({ t: Math.round((Date.now() - t0) / 1000), phase, retainedMb: (await retained()) / 1024 / 1024, unpublished: await unpublished() });

const t0 = Date.now();
// Stalled: nobody reads the slot.
for (let s = 0; s < STALL_SECONDS; s++) {
  for (let i = 0; i < 10; i++) {
    await insertOrders(db, ORDERS_PER_SEC / 10);
    await new Promise((r) => setTimeout(r, 100));
  }
  if (s % 5 === 4) await sample(t0, 'stalled');
}

// Recovered: the relay catches up and advances the slot.
const relay = startLogicalRelay(db, { slot, pollMs: 50, maxChanges: 5_000 });
const tRecover = Date.now();
await waitUntil(async () => (await unpublished()) === 0, 600_000, 500);
const catchUpMs = Date.now() - tRecover;
await relay.stop();
await db.query('CHECKPOINT');
await sample(t0, 'caught up');

await dropSlot(db, slot);
await drop();

const peak = Math.max(...samples.map((s) => s.retainedMb));
await report(
  'wal',
  'WAL retained by a stalled replication slot',
  [
    `${ORDERS_PER_SEC} orders/s for ${STALL_SECONDS} s with the logical relay stopped, then the relay restarted.`,
    `Peak WAL pinned by the slot: ${peak.toFixed(1)} MB (~${((peak * 1024) / (ORDERS_PER_SEC * STALL_SECONDS)).toFixed(2)} KB per order). Catch-up took ${catchUpMs} ms.`,
    'Retention grows without bound while the slot is stalled: alert on pg_replication_slots, or set max_slot_wal_keep_size and keep the polling relay as a fallback.',
    '',
    table(
      ['t (s)', 'Phase', 'WAL retained (MB)', 'Unpublished events'],
      samples.map((s) => [s.t, s.phase, s.retainedMb.toFixed(1), s.unpublished]),
    ),
  ].join('\n'),
  { samples, catchUpMs },
);
process.exit(0);
