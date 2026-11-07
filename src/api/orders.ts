import type { Tx } from '../db/pool.js';
import { appendEvent } from '../outbox.js';

export interface CreateOrderInput {
  customer_id: string;
  amount_minor: number;
  currency: string;
}

export interface HandlerResult {
  status: number;
  body: unknown;
}

export function parseCreateOrder(body: unknown): CreateOrderInput | { error: string } {
  if (typeof body !== 'object' || body === null) return { error: 'body must be a JSON object' };
  const b = body as Record<string, unknown>;
  if (typeof b.customer_id !== 'string' || b.customer_id.length === 0 || b.customer_id.length > 200) {
    return { error: 'customer_id must be a non-empty string' };
  }
  if (typeof b.amount_minor !== 'number' || !Number.isSafeInteger(b.amount_minor) || b.amount_minor <= 0) {
    return { error: 'amount_minor must be a positive integer' };
  }
  if (typeof b.currency !== 'string' || !/^[A-Z]{3}$/.test(b.currency)) {
    return { error: 'currency must be a three-letter ISO code' };
  }
  return { customer_id: b.customer_id, amount_minor: b.amount_minor, currency: b.currency };
}

/** Inserts the order and its order.created event. Caller owns the transaction. */
export async function createOrder(tx: Tx, tenantId: string, input: CreateOrderInput): Promise<HandlerResult> {
  const { rows } = await tx.query<{
    id: string;
    customer_id: string;
    amount_minor: number;
    currency: string;
    status: string;
    created_at: Date;
  }>(
    `INSERT INTO orders (tenant_id, customer_id, amount_minor, currency)
     VALUES ($1, $2, $3, $4)
     RETURNING id, customer_id, amount_minor, currency, status, created_at`,
    [tenantId, input.customer_id, input.amount_minor, input.currency],
  );
  const order = rows[0]!;
  const body = {
    id: order.id,
    customer_id: order.customer_id,
    amount_minor: order.amount_minor,
    currency: order.currency,
    status: order.status,
    created_at: order.created_at.toISOString(),
  };
  await appendEvent(tx, {
    tenantId,
    aggregateType: 'order',
    aggregateId: order.id,
    eventType: 'order.created',
    // Events about one customer can be delivered in order when an endpoint asks for it.
    orderingKey: order.customer_id,
    payload: body,
  });
  return { status: 201, body };
}
