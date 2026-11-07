import { randomUUID } from 'node:crypto';
import type { Tx } from './db/pool.js';

export interface NewEvent {
  tenantId: string;
  aggregateType: string;
  aggregateId: string;
  eventType: string;
  orderingKey?: string | null;
  payload: unknown;
}

/**
 * The only way an event enters the system. It takes a transaction, not a pool,
 * so the event can only ever be written alongside the business change.
 */
export async function appendEvent(tx: Tx, e: NewEvent): Promise<string> {
  const eventId = randomUUID();
  await tx.query(
    `INSERT INTO outbox (tenant_id, aggregate_type, aggregate_id, event_type, event_id, ordering_key, payload)
     VALUES ($1, $2, $3, $4, $5, $6, $7)`,
    [e.tenantId, e.aggregateType, e.aggregateId, e.eventType, eventId, e.orderingKey ?? null, JSON.stringify(e.payload)],
  );
  return eventId;
}
