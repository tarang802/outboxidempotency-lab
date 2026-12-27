import type { AddressInfo } from 'node:net';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { buildPaymentWebhookApp } from '../examples/payment-webhooks/handler.js';
import { FakeProvider } from '../examples/payment-webhooks/fake-provider.js';
import { failpoints } from '../src/failpoints.js';
import { count, createTestDb, type TestDb } from './helpers/db.js';

const SECRET = 'provider_webhook_secret';
let db: TestDb;
let url: string;
let close: () => Promise<void>;

beforeAll(async () => {
  db = await createTestDb();
  const app = buildPaymentWebhookApp(db.pool, SECRET);
  await app.listen({ port: 0, host: '127.0.0.1' });
  url = `http://127.0.0.1:${(app.server.address() as AddressInfo).port}/webhooks/payments`;
  close = () => app.close();
});
afterAll(async () => {
  await close();
  await db.drop();
});
beforeEach(async () => {
  failpoints.reset();
  await db.pool.query('DELETE FROM wallet_ledger; DELETE FROM payments; DELETE FROM processed_events;');
});

const credits = (paymentId: string) => count(db.pool, 'SELECT 1 FROM wallet_ledger WHERE payment_id = $1', [paymentId]);

describe('case study: payment webhooks with processed_events', () => {
  it('credits the wallet once despite redeliveries after 2xx', async () => {
    const provider = new FakeProvider(url, SECRET, { spuriousRedeliveryRate: 1 });
    const { eventId, event } = provider.capture('pay_1', 'cus_1', 50_000);
    await provider.deliver(eventId, event);
    await provider.deliver(eventId, event);
    expect(provider.sent.length).toBeGreaterThanOrEqual(4);
    expect(await credits('pay_1')).toBe(1);
  });

  it('credits once when the provider fires the same event concurrently', async () => {
    const provider = new FakeProvider(url, SECRET);
    const { eventId, event } = provider.capture('pay_2', 'cus_2', 1_000);
    await Promise.all(Array.from({ length: 15 }, () => provider.deliver(eventId, event)));
    expect(await credits('pay_2')).toBe(1);
  });

  it('a crash mid-handler drops the connection, the provider retries, the credit lands once', async () => {
    failpoints.arm('consumer.after_effect_before_dedupe', { times: 3 });
    const provider = new FakeProvider(url, SECRET);
    const { eventId, event } = provider.capture('pay_3', 'cus_3', 2_500);
    await provider.deliver(eventId, event);
    expect(provider.sent.filter((s) => s.status === 'dropped')).toHaveLength(3);
    expect(await credits('pay_3')).toBe(1);
    const { rows } = await db.pool.query("SELECT status FROM payments WHERE payment_id = 'pay_3'");
    expect(rows[0].status).toBe('captured');
  });

  it('many payments with random crashes and redeliveries: every wallet credited exactly once', async () => {
    failpoints.arm('consumer.after_effect_before_dedupe', { times: Infinity, probability: 0.4 });
    const provider = new FakeProvider(url, SECRET, { maxRetries: 50, spuriousRedeliveryRate: 0.3 });
    await Promise.all(
      Array.from({ length: 40 }, (_, i) => {
        const { eventId, event } = provider.capture(`pay_m${i}`, `cus_${i % 5}`, 100 + i);
        return provider.deliver(eventId, event);
      }),
    );
    expect(await count(db.pool, 'SELECT 1 FROM wallet_ledger')).toBe(40);
    expect(await count(db.pool, 'SELECT payment_id FROM wallet_ledger GROUP BY 1 HAVING count(*) > 1')).toBe(0);
    expect(failpoints.hits('consumer.after_effect_before_dedupe')).toBeGreaterThan(0);
  });

  it('rejects a bad signature without touching the wallet', async () => {
    const res = await fetch(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-razorpay-event-id': 'evt_x', 'x-razorpay-signature': 'f'.repeat(64) },
      body: JSON.stringify(new FakeProvider(url, SECRET).capture('pay_x', 'c', 1).event),
    });
    expect(res.status).toBe(400);
    expect(await credits('pay_x')).toBe(0);
  });
});
