import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { startReceiver, type Receiver } from '../src/receiver/simulator.js';
import { relayOnce } from '../src/relay/relay.js';
import { deliverDue, type WorkerOptions } from '../src/delivery/worker.js';
import { createTestDb, truncateAll, type TestDb } from './helpers/db.js';
import { postJson, startApi, type RunningApi } from './helpers/api.js';

let db: TestDb;
let api: RunningApi;
let receiver: Receiver;

beforeAll(async () => {
  db = await createTestDb();
  api = await startApi(db.pool);
  receiver = await startReceiver({ db: db.pool });
});
afterAll(async () => {
  await receiver.close();
  await api.close();
  await db.drop();
});
beforeEach(async () => {
  receiver.reset();
  await truncateAll(db.pool);
});

const opts: WorkerOptions = { maxAttempts: 2, backoff: { baseMs: 1, capMs: 2 }, timeoutMs: 1_000 };
const get = async (path: string, headers: Record<string, string> = {}) => {
  const res = await fetch(`${api.url}${path}`, { headers });
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  return { status: res.status, body: (await res.json()) as any };
};

async function registerEndpoint(name: string, extra: Record<string, unknown> = {}, tenant = 'default') {
  const res = await postJson(
    `${api.url}/v1/endpoints`,
    { url: receiver.urlFor(name), event_types: ['order.created'], ...extra },
    { 'x-tenant-id': tenant },
  );
  expect(res.status).toBe(201);
  const body = JSON.parse(res.text);
  receiver.configure(name, { secrets: [body.secret] });
  return body;
}

describe('endpoints API', () => {
  it('registers an endpoint and returns its secret once', async () => {
    const e = await registerEndpoint('a', { max_concurrency: 2, ordering_mode: 'ordered' });
    expect(e.secret).toMatch(/^whsec_/);
    expect(e).toMatchObject({ max_concurrency: 2, ordering_mode: 'ordered' });
  });

  it('validates input', async () => {
    for (const body of [
      { url: 'ftp://x', event_types: ['a'] },
      { url: 'http://x', event_types: [] },
      { url: 'http://x', event_types: ['a'], max_concurrency: 0 },
      { url: 'http://x', event_types: ['a'], ordering_mode: 'sorted' },
    ]) {
      expect((await postJson(`${api.url}/v1/endpoints`, body)).status).toBe(400);
    }
  });

  it('rotation keeps the previous secret valid until it is retired', async () => {
    const e = await registerEndpoint('rot');
    const rotated = JSON.parse((await postJson(`${api.url}/v1/endpoints/${e.id}/rotate-secret`, {})).text);
    expect(rotated.secret).not.toBe(e.secret);

    // A receiver that has not switched yet still verifies: the sender signs with both.
    receiver.configure('rot', { secrets: [e.secret] });
    await postJson(`${api.url}/v1/orders`, { customer_id: 'c', amount_minor: 1, currency: 'INR' });
    await relayOnce(db.pool);
    await deliverDue(db.pool, opts);
    expect(receiver.stats('rot').rejectedSignatures).toBe(0);
    expect(receiver.stats('rot').acceptedEvents).toBe(1);
  });
});

describe('deliveries API and replay', () => {
  it('lists by status, shows attempts, and replays a dead delivery with the same event id', async () => {
    const e = await registerEndpoint('down');
    receiver.configure('down', { secrets: [e.secret], status: 503 });
    await postJson(`${api.url}/v1/orders`, { customer_id: 'c', amount_minor: 1, currency: 'INR' });
    await relayOnce(db.pool);
    await deliverDue(db.pool, opts);
    await new Promise((r) => setTimeout(r, 10));
    await deliverDue(db.pool, opts);

    const dead = await get('/v1/deliveries?status=dead');
    expect(dead.body.data).toHaveLength(1);
    const d = dead.body.data[0];
    expect((await get('/v1/deliveries?status=delivered')).body.data).toHaveLength(0);
    expect((await get('/v1/deliveries?status=bogus')).status).toBe(400);

    const detail = await get(`/v1/deliveries/${d.id}`);
    expect(detail.body.attempts.map((a: { http_status: number }) => a.http_status)).toEqual([503, 503]);

    // Pending deliveries cannot be replayed; dead ones can.
    receiver.configure('down', { secrets: [e.secret] });
    const replay = await postJson(`${api.url}/v1/deliveries/${d.id}/replay`, {});
    expect(replay.status).toBe(202);
    expect((await postJson(`${api.url}/v1/deliveries/${d.id}/replay`, {})).status).toBe(409);

    await deliverDue(db.pool, opts);
    const after = await get(`/v1/deliveries/${d.id}`);
    expect(after.body.status).toBe('delivered');
    expect(after.body.attempts).toHaveLength(3);
    // Same event id every time; the replay passed timestamp verification, so it was re-signed.
    expect(receiver.arrivals('down')).toEqual([d.event_id, d.event_id, d.event_id]);
    expect(receiver.stats('down').rejectedSignatures).toBe(0);
  });

  it('a replay gets a fresh retry budget', async () => {
    const e = await registerEndpoint('budget');
    receiver.configure('budget', { secrets: [e.secret], status: 500 });
    await postJson(`${api.url}/v1/orders`, { customer_id: 'c', amount_minor: 1, currency: 'INR' });
    await relayOnce(db.pool);
    for (let i = 0; i < 2; i++) {
      await deliverDue(db.pool, opts);
      await new Promise((r) => setTimeout(r, 10));
    }
    const [d] = (await get('/v1/deliveries?status=dead')).body.data;
    await postJson(`${api.url}/v1/deliveries/${d.id}/replay`, {});
    await deliverDue(db.pool, opts);
    // One failure after replay: still failed, not dead, because the budget restarted.
    expect((await get(`/v1/deliveries/${d.id}`)).body.status).toBe('failed');
  });

  it('is tenant-scoped', async () => {
    await registerEndpoint('t1', {}, 'tenant-1');
    await postJson(`${api.url}/v1/orders`, { customer_id: 'c', amount_minor: 1, currency: 'INR' }, { 'x-tenant-id': 'tenant-1' });
    await relayOnce(db.pool);
    const mine = await get('/v1/deliveries', { 'x-tenant-id': 'tenant-1' });
    const theirs = await get('/v1/deliveries', { 'x-tenant-id': 'tenant-2' });
    expect(mine.body.data).toHaveLength(1);
    expect(theirs.body.data).toHaveLength(0);
    const id = mine.body.data[0].id;
    expect((await get(`/v1/deliveries/${id}`, { 'x-tenant-id': 'tenant-2' })).status).toBe(404);
    const res = await fetch(`${api.url}/v1/deliveries/${id}/replay`, { method: 'POST', headers: { 'x-tenant-id': 'tenant-2' } });
    expect(res.status).toBe(404);
  });
});
