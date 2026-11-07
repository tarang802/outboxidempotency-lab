import { randomBytes } from 'node:crypto';
import { withTx, type Db } from './db/pool.js';

export type OrderingMode = 'unordered' | 'ordered';

export interface NewEndpoint {
  tenantId: string;
  url: string;
  eventTypes: string[];
  maxConcurrency?: number;
  orderingMode?: OrderingMode;
  secret?: string;
}

export interface Endpoint {
  id: string;
  tenant_id: string;
  url: string;
  secret_current: string;
  secret_previous: string | null;
  status: 'active' | 'disabled';
  max_concurrency: number;
  ordering_mode: OrderingMode;
  consecutive_failures: number;
  paused_until: Date | null;
}

export function generateSecret(): string {
  return `whsec_${randomBytes(24).toString('base64url')}`;
}

export async function createEndpoint(db: Db, e: NewEndpoint): Promise<Endpoint> {
  return withTx(db, async (tx) => {
    const { rows } = await tx.query<Endpoint>(
      `INSERT INTO endpoints (tenant_id, url, secret_current, max_concurrency, ordering_mode)
       VALUES ($1, $2, $3, $4, $5)
       RETURNING *`,
      [e.tenantId, e.url, e.secret ?? generateSecret(), e.maxConcurrency ?? 4, e.orderingMode ?? 'unordered'],
    );
    const endpoint = rows[0]!;
    for (const type of new Set(e.eventTypes)) {
      await tx.query('INSERT INTO subscriptions (endpoint_id, event_type) VALUES ($1, $2)', [endpoint.id, type]);
    }
    return endpoint;
  });
}

/**
 * Starts a rotation: the old secret stays valid as `secret_previous` so
 * receivers can switch over without dropping deliveries.
 */
export async function rotateSecret(db: Db, tenantId: string, endpointId: string): Promise<Endpoint | null> {
  const { rows } = await db.query<Endpoint>(
    `UPDATE endpoints SET secret_previous = secret_current, secret_current = $3
     WHERE id = $1 AND tenant_id = $2
     RETURNING *`,
    [endpointId, tenantId, generateSecret()],
  );
  return rows[0] ?? null;
}

/** Ends a rotation once receivers have the new secret. */
export async function finishRotation(db: Db, tenantId: string, endpointId: string): Promise<void> {
  await db.query('UPDATE endpoints SET secret_previous = NULL WHERE id = $1 AND tenant_id = $2', [endpointId, tenantId]);
}
