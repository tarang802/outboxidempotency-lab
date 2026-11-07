import { withTx, type Db, type Tx } from '../db/pool.js';

export interface ClaimOptions {
  workerId: string;
  limit: number;
  leaseMs: number;
  maxAttempts: number;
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

const DUE = `
  d.status IN ('pending', 'failed')
  AND d.next_attempt_at <= now()
  AND (d.lease_expires_at IS NULL OR d.lease_expires_at < now())`;

/**
 * A lease that expired after the final allowed attempt means the worker died
 * on its last try. Without this sweep that delivery would be retried forever.
 */
export async function sweepExhaustedLeases(tx: Tx, maxAttempts: number): Promise<number> {
  const res = await tx.query(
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

/** Leases the given (already locked) deliveries and opens an attempt row for each. */
export async function lease(tx: Tx, ids: number[], opts: ClaimOptions): Promise<ClaimedDelivery[]> {
  if (ids.length === 0) return [];
  const leased = await tx.query<{ id: number; attempt_count: number }>(
    `UPDATE deliveries
     SET lease_owner = $2,
         lease_expires_at = now() + make_interval(secs => $3::double precision / 1000),
         attempt_count = attempt_count + 1
     WHERE id = ANY($1::bigint[])
     RETURNING id, attempt_count`,
    [ids, opts.workerId, opts.leaseMs],
  );

  // An attempt row with no outcome belongs to a worker that died after sending.
  await tx.query(
    `UPDATE delivery_attempts
     SET error = 'worker lost before recording the result'
     WHERE delivery_id = ANY($1::bigint[]) AND duration_ms IS NULL AND http_status IS NULL AND error IS NULL`,
    [ids],
  );

  const attempts = await tx.query<{ id: number; delivery_id: number; attempt_no: number }>(
    `INSERT INTO delivery_attempts (delivery_id, attempt_no)
     SELECT * FROM unnest($1::bigint[], $2::int[])
     RETURNING id, delivery_id, attempt_no`,
    [leased.rows.map((r) => r.id), leased.rows.map((r) => r.attempt_count)],
  );
  const attemptByDelivery = new Map(attempts.rows.map((a) => [a.delivery_id, a]));

  const details = await tx.query<{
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
    `SELECT d.id, d.event_id, d.endpoint_id, d.ordering_key,
            e.url, e.secret_current, e.secret_previous,
            o.event_type, o.payload, o.created_at
     FROM deliveries d
     JOIN endpoints e ON e.id = d.endpoint_id
     JOIN outbox o ON o.event_id = d.event_id
     WHERE d.id = ANY($1::bigint[])
     ORDER BY d.outbox_id`,
    [ids],
  );

  return details.rows.map((r) => {
    const a = attemptByDelivery.get(r.id)!;
    return {
      id: r.id,
      eventId: r.event_id,
      endpointId: r.endpoint_id,
      attemptNo: a.attempt_no,
      attemptId: a.id,
      url: r.url,
      secrets: r.secret_previous ? [r.secret_current, r.secret_previous] : [r.secret_current],
      eventType: r.event_type,
      payload: r.payload,
      eventCreatedAt: r.created_at,
      orderingKey: r.ordering_key,
    };
  });
}

/** Oldest-due-first across all endpoints. No per-endpoint limits. */
export async function claimFifo(db: Db, opts: ClaimOptions): Promise<ClaimedDelivery[]> {
  return withTx(db, async (tx) => {
    await sweepExhaustedLeases(tx, opts.maxAttempts);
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
