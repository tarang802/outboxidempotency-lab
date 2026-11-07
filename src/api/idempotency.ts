import { createHash } from 'node:crypto';
import { withTx, type Db, type Tx } from '../db/pool.js';
import { failpoint } from '../failpoints.js';
import type { HandlerResult } from './orders.js';

export const IDEMPOTENCY_HEADER = 'idempotency-key';
const KEY_PATTERN = /^[\x21-\x7e]{1,255}$/;

export function isValidKey(key: string): boolean {
  return KEY_PATTERN.test(key);
}

/** JSON with object keys sorted at every level, so key order never changes the fingerprint. */
export function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value) ?? 'null';
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
  const entries = Object.keys(value as object)
    .sort()
    .filter((k) => (value as Record<string, unknown>)[k] !== undefined)
    .map((k) => `${JSON.stringify(k)}:${canonicalJson((value as Record<string, unknown>)[k])}`);
  return `{${entries.join(',')}}`;
}

export function requestFingerprint(method: string, path: string, body: unknown): string {
  return createHash('sha256')
    .update(`${method.toUpperCase()}\n${path}\n${canonicalJson(body ?? null)}`)
    .digest('hex');
}

export interface IdempotentResult extends HandlerResult {
  replayed: boolean;
}

/**
 * Stripe-style idempotent execution, entirely inside one transaction:
 *
 *   insert key row -> do the work -> store the response -> commit
 *
 * The primary key on (tenant_id, key) is the lock. A concurrent request with
 * the same key blocks on that index until the first transaction finishes:
 * - first committed  -> the insert is a no-op and we return the stored response
 * - first rolled back -> the insert succeeds and this request does the work
 *
 * A crash before commit therefore rolls back everything and a retry safely
 * re-executes; a crash after commit leaves a stored response for the retry.
 */
export async function runIdempotent(
  db: Db,
  req: { tenantId: string; key: string; fingerprint: string },
  work: (tx: Tx) => Promise<HandlerResult>,
): Promise<IdempotentResult> {
  return withTx(db, async (tx) => {
    const inserted = await tx.query(
      `INSERT INTO idempotency_keys (tenant_id, key, request_fingerprint)
       VALUES ($1, $2, $3)
       ON CONFLICT (tenant_id, key) DO NOTHING`,
      [req.tenantId, req.key, req.fingerprint],
    );

    if (inserted.rowCount === 0) {
      const { rows } = await tx.query<{
        request_fingerprint: string;
        response_status: number | null;
        response_body: unknown;
      }>(
        `SELECT request_fingerprint, response_status, response_body
         FROM idempotency_keys WHERE tenant_id = $1 AND key = $2`,
        [req.tenantId, req.key],
      );
      const stored = rows[0]!;
      if (stored.request_fingerprint !== req.fingerprint) {
        return {
          status: 422,
          body: {
            error: 'idempotency_key_reused',
            message: 'This Idempotency-Key was already used with a different request.',
          },
          replayed: false,
        };
      }
      if (stored.response_status === null) {
        // Unreachable while all work happens in this transaction; kept for work that
        // escapes the database (an in-progress state would live here).
        return { status: 409, body: { error: 'request_in_progress' }, replayed: false };
      }
      return { status: stored.response_status, body: stored.response_body, replayed: true };
    }

    const result = await work(tx);
    // Send back what PostgreSQL stored (jsonb normalises key order), so the
    // first response and every replay are byte-for-byte identical.
    const { rows } = await tx.query<{ response_body: unknown }>(
      `UPDATE idempotency_keys SET response_status = $3, response_body = $4
       WHERE tenant_id = $1 AND key = $2
       RETURNING response_body`,
      [req.tenantId, req.key, result.status, JSON.stringify(result.body)],
    );
    failpoint('api.before_commit');
    return { status: result.status, body: rows[0]!.response_body, replayed: false };
  });
}

/** Keys older than the retention window can be dropped; a retry after that re-executes. */
export async function purgeExpiredKeys(db: Db, olderThanMs: number): Promise<number> {
  const res = await db.query(
    `DELETE FROM idempotency_keys WHERE created_at < now() - make_interval(secs => $1::double precision / 1000)`,
    [olderThanMs],
  );
  return res.rowCount ?? 0;
}
