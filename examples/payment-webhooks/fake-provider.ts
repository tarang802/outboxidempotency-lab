import { createHmac, randomUUID } from 'node:crypto';
import type { PaymentEvent } from './handler.js';

/**
 * A stand-in payment provider. It signs like the real thing and retries like
 * the real thing: any non-2xx or dropped connection is retried, and it may
 * also send an event again even after a 2xx.
 */
export class FakeProvider {
  readonly sent: { eventId: string; status: number | 'dropped' }[] = [];

  constructor(
    private readonly url: string,
    private readonly secret: string,
    private readonly opts: { maxRetries?: number; spuriousRedeliveryRate?: number; random?: () => number } = {},
  ) {}

  capture(paymentId: string, customerId: string, amount: number): { eventId: string; event: PaymentEvent } {
    return {
      eventId: `evt_${randomUUID().replace(/-/g, '').slice(0, 14)}`,
      event: {
        event: 'payment.captured',
        payload: { payment: { entity: { id: paymentId, amount, notes: { customer_id: customerId, order_ref: `order_${paymentId}` } } } },
      },
    };
  }

  private async sendOnce(eventId: string, body: string): Promise<number | 'dropped'> {
    try {
      const res = await fetch(this.url, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-razorpay-event-id': eventId,
          'x-razorpay-signature': createHmac('sha256', this.secret).update(body).digest('hex'),
        },
        body,
      });
      await res.arrayBuffer();
      return res.status;
    } catch {
      return 'dropped';
    }
  }

  /** Delivers until acknowledged (or out of retries), then maybe once more for good measure. */
  async deliver(eventId: string, event: PaymentEvent): Promise<void> {
    const body = JSON.stringify(event);
    const random = this.opts.random ?? Math.random;
    for (let i = 0; i <= (this.opts.maxRetries ?? 10); i++) {
      const status = await this.sendOnce(eventId, body);
      this.sent.push({ eventId, status });
      if (typeof status === 'number' && status >= 200 && status < 300) break;
    }
    if (random() < (this.opts.spuriousRedeliveryRate ?? 0)) {
      this.sent.push({ eventId, status: await this.sendOnce(eventId, body) });
    }
  }
}
