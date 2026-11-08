import { withTx, type Db, type Tx } from '../db/pool.js';

export interface ClaimOptions {
  workerId: string;
  limit: number;
  leaseMs: number;
}

export interface ClaimedDelivery {
  id: number;
  eventId: string;
  endpointId: string;
  /** Attempt number of this try; also the fencing token for recording it. */
  attemptNo: number;
  attemptId: number;
  url: string;
  secrets: string[];
  eventType: string;
  payload: unknown;
  eventCreatedAt: Date;
  orderingKey: string | null;
}

/**
 * A delivery is due when its retry time has come and nobody holds its lease.
 * For an endpoint in `ordered` mode it must also be the oldest unfinished
 * delivery for its ordering_key, so at most one per key is in flight and later
 * events wait behind a failing one. A dead delivery no longer blocks its key.
 */
const DUE = `
  d.status IN ('pending', 'failed')
  AND d.next_attempt_at <= now()
  AND (d.lease_expires_at IS NULL OR d.lease_expires_at < now())
  AND (
    d.ordering_key IS NULL
    OR NOT EXISTS (SELECT 1 FROM endpoints oe WHERE oe.id = d.endpoint_id AND oe.ordering_mode = 'ordered')
    OR NOT EXISTS (
      SELECT 1 FROM deliveries p
      WHERE p.endpoint_id = d.endpoint_id
        AND p.ordering_key = d.ordering_key
        AND p.outbox_id < d.outbox_id
        AND p.status IN ('pending', 'failed')
    )
  )`;

/**
 * A lease that expired after the final allowed attempt means the worker died
 * on its last try. Without this sweep that delivery would be retried forever.
 * Workers run it periodically, not on every claim.
 */
export async function sweepExhaustedLeases(db: Db | Tx, maxAttempts: number): Promise<number> {
  const res = await db.query(
    `UPDATE deliveries
     SET status = 'dead', last_error = 'worker lost during the final attempt',
         lease_owner = NULL, lease_expires_at = NULL
     WHERE status IN ('pending', 'failed')
       AND lease_expires_at < now()
       AND attempt_count - attempts_before_replay >= $1`,
    [maxAttempts],
  );
  return res.rowCount ?? 0;
}

/**
 * Leases the given (already locked) deliveries and opens an attempt row for
 * each, in one statement. Any earlier attempt row with no outcome belonged to
 * a worker that died after sending; it is marked as such.
 */
export async function lease(tx: Tx, ids: number[], opts: ClaimOptions): Promise<ClaimedDelivery[]> {
  if (ids.length === 0) return [];
  const { rows } = await tx.query<{
    attempt_id: number;
    attempt_no: number;
    id: number;
    event_id: string;
    endpoint_id: string;
    ordering_key: string | null;
    url: string;
    secret_current: string;
    secret_previous: string | null;
    event_type: string;
    payload: unknown;
    created_at: Date;
  }>(
    `WITH leased AS (
       UPDATE deliveries
       SET lease_owner = $2,
           lease_expires_at = now() + make_interval(secs => $3::double precision / 1000),
           attempt_count = attempt_count + 1
       WHERE id = ANY($1::bigint[])
       RETURNING id, attempt_count
     ),
     orphaned AS (
       UPDATE delivery_attempts
       SET error = 'worker lost before recording the result'
       WHERE delivery_id = ANY($1::bigint[]) AND duration_ms IS NULL AND http_status IS NULL AND error IS NULL
     ),
     opened AS (
       INSERT INTO delivery_attempts (delivery_id, attempt_no)
       SELECT id, attempt_count FROM leased
       RETURNING id, delivery_id, attempt_no
     )
     SELECT a.id AS attempt_id, a.attempt_no,
            d.id, d.event_id, d.endpoint_id, d.ordering_key,
            e.url, e.secret_current, e.secret_previous,
            o.event_type, o.payload, o.created_at
     FROM opened a
     JOIN deliveries d ON d.id = a.delivery_id
     JOIN endpoints e ON e.id = d.endpoint_id
     JOIN outbox o ON o.event_id = d.event_id
     ORDER BY d.outbox_id`,
    [ids, opts.workerId, opts.leaseMs],
  );

  return rows.map((r) => ({
    id: r.id,
    eventId: r.event_id,
    endpointId: r.endpoint_id,
    attemptNo: r.attempt_no,
    attemptId: r.attempt_id,
    url: r.url,
    secrets: r.secret_previous ? [r.secret_current, r.secret_previous] : [r.secret_current],
    eventType: r.event_type,
    payload: r.payload,
    eventCreatedAt: r.created_at,
    orderingKey: r.ordering_key,
  }));
}

export interface FairClaimOptions extends ClaimOptions {
  /** Consecutive failures at which the breaker is open; after the pause one probe is allowed. */
  breakerThreshold: number;
}

/**
 * Fair claiming, so one bad endpoint cannot starve the others:
 *
 * - round robin: endpoints are visited least-recently-claimed first, and the
 *   claim budget is dealt out one delivery per endpoint per round
 * - concurrency cap: an endpoint never has more than max_concurrency leased
 *   deliveries across all workers (its row is locked while we count)
 * - breaker: a paused endpoint is skipped; once the pause ends it is
 *   half-open and gets a single probe until a success closes it
 *
 * Workers lock endpoint rows with SKIP LOCKED, so concurrent workers spread
 * across different endpoints instead of queueing on the same one.
 */
export async function claimFair(db: Db, opts: FairClaimOptions): Promise<ClaimedDelivery[]> {
  return withTx(db, async (tx) => {
    // At-capacity endpoints are filtered here only as a hint, so they do not
    // crowd the LIMIT window; the authoritative count comes after the lock.
    const { rows: locked } = await tx.query<{ id: string }>(
      `SELECT e.id
       FROM endpoints e
       WHERE e.status = 'active'
         AND (e.paused_until IS NULL OR e.paused_until <= now())
         AND (SELECT count(*) FROM deliveries d
              WHERE d.endpoint_id = e.id AND d.status IN ('pending', 'failed') AND d.lease_expires_at > now())
             < CASE WHEN e.consecutive_failures >= $2 THEN 1 ELSE e.max_concurrency END
         AND EXISTS (SELECT 1 FROM deliveries d WHERE d.endpoint_id = e.id AND ${DUE})
       ORDER BY e.last_claimed_at NULLS FIRST, e.id
       LIMIT $1
       FOR UPDATE OF e SKIP LOCKED`,
      [opts.limit, opts.breakerThreshold],
    );
    if (locked.length === 0) return [];

    // A fresh statement sees every lease committed by whoever held these locks
    // before us; the first statement's snapshot may predate them.
    const { rows: counted } = await tx.query<{ id: string; slots: number }>(
      `SELECT e.id,
              CASE WHEN e.consecutive_failures >= $2 THEN 1 ELSE e.max_concurrency END
              - (SELECT count(*)::int FROM deliveries d
                 WHERE d.endpoint_id = e.id AND d.status IN ('pending', 'failed')
                   AND d.lease_expires_at > clock_timestamp()) AS slots
       FROM endpoints e
       WHERE e.id = ANY($1::uuid[])`,
      [locked.map((e) => e.id), opts.breakerThreshold],
    );
    const slotsById = new Map(counted.map((c) => [c.id, c.slots]));
    const endpoints = locked
      .map((e) => ({ id: e.id, slots: slotsById.get(e.id) ?? 0 }))
      .filter((e) => e.slots > 0);
    if (endpoints.length === 0) return [];

    // Deal the budget out one per endpoint per round.
    const share = new Map(endpoints.map((e) => [e.id, 0]));
    let budget = opts.limit;
    for (let dealt = true; budget > 0 && dealt; ) {
      dealt = false;
      for (const e of endpoints) {
        if (budget === 0) break;
        if (share.get(e.id)! < e.slots) {
          share.set(e.id, share.get(e.id)! + 1);
          budget -= 1;
          dealt = true;
        }
      }
    }
    const dealtTo = endpoints.filter((e) => share.get(e.id)! > 0);

    // Each endpoint's share in one statement.
    const { rows } = await tx.query<{ id: number; endpoint_id: string }>(
      `SELECT x.id, x.endpoint_id
       FROM unnest($1::uuid[], $2::int[]) AS s(endpoint_id, n)
       CROSS JOIN LATERAL (
         SELECT d.id, d.endpoint_id FROM deliveries d
         WHERE d.endpoint_id = s.endpoint_id AND ${DUE}
         ORDER BY d.next_attempt_at, d.id
         LIMIT s.n
         FOR UPDATE OF d SKIP LOCKED
       ) x`,
      [dealtTo.map((e) => e.id), dealtTo.map((e) => share.get(e.id)!)],
    );
    const served = [...new Set(rows.map((r) => r.endpoint_id))];
    if (served.length > 0) {
      await tx.query('UPDATE endpoints SET last_claimed_at = clock_timestamp() WHERE id = ANY($1::uuid[])', [served]);
    }
    return lease(
      tx,
      rows.map((r) => r.id),
      opts,
    );
  });
}

/** Oldest-due-first across all endpoints. No per-endpoint limits. */
export async function claimFifo(db: Db, opts: ClaimOptions): Promise<ClaimedDelivery[]> {
  return withTx(db, async (tx) => {
    const { rows } = await tx.query<{ id: number }>(
      `SELECT d.id FROM deliveries d
       WHERE ${DUE}
         AND EXISTS (SELECT 1 FROM endpoints e WHERE e.id = d.endpoint_id AND e.status = 'active')
       ORDER BY d.next_attempt_at, d.id
       LIMIT $1
       FOR UPDATE SKIP LOCKED`,
      [opts.limit],
    );
    return lease(
      tx,
      rows.map((r) => r.id),
      opts,
    );
  });
}
