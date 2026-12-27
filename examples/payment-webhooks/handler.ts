import { createHmac, timingSafeEqual } from 'node:crypto';
import Fastify, { type FastifyInstance } from 'fastify';
import { processOnce } from '../../src/consumer/processed.js';
import type { Db } from '../../src/db/pool.js';
import { isCrash } from '../../src/failpoints.js';

/**
 * A payment-provider webhook handler in the style of Razorpay's: the provider
 * signs the raw body with HMAC-SHA256 (X-Razorpay-Signature, no timestamp),
 * identifies each event (X-Razorpay-Event-Id), and retries anything that is
 * not a 2xx, so the same event routinely arrives more than once.
 *
 * The handler credits the customer's wallet when a payment is captured. The
 * credit, the payment status change and the processed_events row commit
 * together, so however often the event arrives, the wallet is credited once.
 */

export const CONSUMER = 'payments:wallet-credit';

export interface PaymentEvent {
  event: 'payment.authorized' | 'payment.captured';
  payload: { payment: { entity: { id: string; amount: number; notes: { customer_id: string; order_ref: string } } } };
}

export function verifyProviderSignature(rawBody: string, signature: string | undefined, secret: string): boolean {
  if (!signature || !/^[0-9a-f]{64}$/.test(signature)) return false;
  const expected = createHmac('sha256', secret).update(rawBody).digest('hex');
  return timingSafeEqual(Buffer.from(expected), Buffer.from(signature));
}

export async function handlePaymentEvent(db: Db, eventId: string, e: PaymentEvent): Promise<'processed' | 'duplicate' | 'ignored'> {
  const p = e.payload.payment.entity;
  if (e.event === 'payment.authorized') {
    // Upsert-style handling is naturally idempotent; no dedupe row needed.
    await db.query(
      `INSERT INTO payments (payment_id, order_ref, amount_minor, status) VALUES ($1, $2, $3, 'authorized')
       ON CONFLICT (payment_id) DO NOTHING`,
      [p.id, p.notes.order_ref, p.amount],
    );
    return 'ignored';
  }
  return processOnce(db, CONSUMER, eventId, async (tx) => {
    await tx.query(
      `INSERT INTO payments (payment_id, order_ref, amount_minor, status) VALUES ($1, $2, $3, 'captured')
       ON CONFLICT (payment_id) DO UPDATE SET status = 'captured', updated_at = now()`,
      [p.id, p.notes.order_ref, p.amount],
    );
    await tx.query('INSERT INTO wallet_ledger (customer_id, payment_id, amount_minor) VALUES ($1, $2, $3)', [
      p.notes.customer_id,
      p.id,
      p.amount,
    ]);
  });
}

export function buildPaymentWebhookApp(db: Db, secret: string): FastifyInstance {
  const app = Fastify({ logger: false });
  app.addContentTypeParser('application/json', { parseAs: 'string' }, (_req, body, done) => done(null, body));

  app.post('/webhooks/payments', async (req, reply) => {
    const raw = typeof req.body === 'string' ? req.body : '';
    const signature = req.headers['x-razorpay-signature'];
    if (!verifyProviderSignature(raw, typeof signature === 'string' ? signature : undefined, secret)) {
      return reply.code(400).send({ error: 'invalid signature' });
    }
    const eventId = req.headers['x-razorpay-event-id'];
    if (typeof eventId !== 'string' || eventId.length === 0) return reply.code(400).send({ error: 'missing event id' });
    try {
      const outcome = await handlePaymentEvent(db, eventId, JSON.parse(raw) as PaymentEvent);
      // Duplicates are acknowledged too, or the provider keeps retrying.
      return reply.code(200).send({ ok: true, outcome });
    } catch (err) {
      if (isCrash(err)) {
        reply.hijack();
        req.raw.socket.destroy();
        return;
      }
      throw err;
    }
  });
  return app;
}
