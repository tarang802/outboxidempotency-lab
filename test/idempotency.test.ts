import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import fc from 'fast-check';
import { canonicalJson, requestFingerprint } from '../src/api/idempotency.js';
import { failpoints } from '../src/failpoints.js';
import { count, createTestDb, truncateAll, type TestDb } from './helpers/db.js';
import { postJson, postWithRetry, startApi, type RunningApi } from './helpers/api.js';

let db: TestDb;
let api: RunningApi;

beforeAll(async () => {
  db = await createTestDb(60);
  api = await startApi(db.pool);
});
afterAll(async () => {
  await api.close();
  await db.drop();
});
beforeEach(async () => {
  failpoints.reset();
  await truncateAll(db.pool);
});

const order = { customer_id: 'cus_42', amount_minor: 5000, currency: 'INR' };

function reverseKeys(v: unknown): unknown {
  if (Array.isArray(v)) return v.map(reverseKeys);
  if (v === null || typeof v !== 'object') return v;
  return Object.fromEntries(
    Object.keys(v)
      .reverse()
      .map((k) => [k, reverseKeys((v as Record<string, unknown>)[k])]),
  );
}
const orders = () => count(db.pool, 'SELECT 1 FROM orders');
const events = () => count(db.pool, 'SELECT 1 FROM outbox');

describe('guarantee: one key with one request produces one order and identical responses', () => {
  it('a sequential retry returns the stored response byte for byte', async () => {
    const first = await postJson(`${api.url}/v1/orders`, order, { 'idempotency-key': 'k-seq' });
    const second = await postJson(`${api.url}/v1/orders`, order, { 'idempotency-key': 'k-seq' });

    expect(first.status).toBe(201);
    expect(second.status).toBe(201);
    expect(second.text).toBe(first.text);
    expect(first.headers.get('idempotent-replayed')).toBeNull();
    expect(second.headers.get('idempotent-replayed')).toBe('true');
    expect(await orders()).toBe(1);
    expect(await events()).toBe(1);
  });

  it('N parallel clients with the same key: one order, one event, N identical responses', async () => {
    const N = 50;
    const results = await Promise.all(
      Array.from({ length: N }, () => postJson(`${api.url}/v1/orders`, order, { 'idempotency-key': 'k-par' })),
    );

    expect(results.every((r) => r.status === 201)).toBe(true);
    expect(new Set(results.map((r) => r.text)).size).toBe(1);
    expect(results.filter((r) => r.headers.get('idempotent-replayed') === 'true')).toHaveLength(N - 1);
    expect(await orders()).toBe(1);
    expect(await events()).toBe(1);
  });

  it('property: any mix of keys and parallel duplicates yields one order per distinct key', async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(fc.constantFrom('a', 'b', 'c', 'd', 'e'), { minLength: 1, maxLength: 30 }),
        async (keys) => {
          await truncateAll(db.pool);
          const results = await Promise.all(
            keys.map((k) => postJson(`${api.url}/v1/orders`, order, { 'idempotency-key': `prop-${k}` })),
          );
          const byKey = new Map<string, Set<string>>();
          keys.forEach((k, i) => {
            const s = byKey.get(k) ?? new Set();
            s.add(results[i]!.text);
            byKey.set(k, s);
          });
          expect(await orders()).toBe(byKey.size);
          for (const texts of byKey.values()) expect(texts.size).toBe(1);
        },
      ),
      { numRuns: 15 },
    );
  });

  it('keys are scoped per tenant', async () => {
    const a = await postJson(`${api.url}/v1/orders`, order, { 'idempotency-key': 'shared', 'x-tenant-id': 't1' });
    const b = await postJson(`${api.url}/v1/orders`, order, { 'idempotency-key': 'shared', 'x-tenant-id': 't2' });
    expect(JSON.parse(a.text).id).not.toBe(JSON.parse(b.text).id);
    expect(await orders()).toBe(2);
  });
});

describe('guarantee: one key with a different request is rejected', () => {
  it('same key, different body -> 422 and nothing written', async () => {
    await postJson(`${api.url}/v1/orders`, order, { 'idempotency-key': 'k-conflict' });
    const conflict = await postJson(
      `${api.url}/v1/orders`,
      { ...order, amount_minor: 9999 },
      { 'idempotency-key': 'k-conflict' },
    );
    expect(conflict.status).toBe(422);
    expect(JSON.parse(conflict.text).error).toBe('idempotency_key_reused');
    expect(await orders()).toBe(1);
  });

  it('parallel requests with one key but different bodies: exactly one wins, the rest get 422', async () => {
    const results = await Promise.all(
      Array.from({ length: 20 }, (_, i) =>
        postJson(`${api.url}/v1/orders`, { ...order, amount_minor: 100 + i }, { 'idempotency-key': 'k-race' }),
      ),
    );
    expect(results.filter((r) => r.status === 201)).toHaveLength(1);
    expect(results.filter((r) => r.status === 422)).toHaveLength(19);
    expect(await orders()).toBe(1);
  });

  it('reordering JSON keys is the same request, not a conflict', async () => {
    await postJson(`${api.url}/v1/orders`, order, { 'idempotency-key': 'k-order' });
    const reordered = await postJson(
      `${api.url}/v1/orders`,
      { currency: 'INR', amount_minor: 5000, customer_id: 'cus_42' },
      { 'idempotency-key': 'k-order' },
    );
    expect(reordered.status).toBe(201);
    expect(await orders()).toBe(1);
  });
});

describe('crashes around the idempotent transaction', () => {
  it('crash after commit, before response: the retry gets the stored response, one order', async () => {
    failpoints.arm('api.after_commit_before_response');
    const res = await postWithRetry(`${api.url}/v1/orders`, order, { 'idempotency-key': 'k-crash-after' });

    expect(res.tries).toBe(2);
    expect(res.status).toBe(201);
    expect(res.headers.get('idempotent-replayed')).toBe('true');
    expect(await orders()).toBe(1);
    expect(await events()).toBe(1);
  });

  it('crash before commit: everything rolls back and the retry executes once', async () => {
    failpoints.arm('api.before_commit');
    const res = await postWithRetry(`${api.url}/v1/orders`, order, { 'idempotency-key': 'k-crash-before' });

    expect(res.tries).toBe(2);
    expect(res.status).toBe(201);
    expect(res.headers.get('idempotent-replayed')).toBeNull();
    expect(await orders()).toBe(1);
    expect(await events()).toBe(1);
  });

  it('without a key, the same crash creates a duplicate order (the problem being solved)', async () => {
    failpoints.arm('api.after_commit_before_response');
    await postWithRetry(`${api.url}/v1/orders`, order);
    expect(await orders()).toBe(2);
  });
});

describe('request fingerprint', () => {
  it('rejects malformed keys', async () => {
    const res = await postJson(`${api.url}/v1/orders`, order, { 'idempotency-key': 'has space' });
    expect(res.status).toBe(400);
  });

  it('property: canonical JSON ignores key order at every depth', () => {
    fc.assert(
      fc.property(fc.object(), (obj) => {
        expect(canonicalJson(reverseKeys(obj))).toBe(canonicalJson(obj));
      }),
    );
  });

  it('property: different bodies, methods or paths give different fingerprints', () => {
    fc.assert(
      fc.property(fc.jsonValue(), fc.jsonValue(), (a, b) => {
        fc.pre(canonicalJson(a) !== canonicalJson(b));
        expect(requestFingerprint('POST', '/v1/orders', a)).not.toBe(requestFingerprint('POST', '/v1/orders', b));
      }),
    );
    expect(requestFingerprint('POST', '/v1/orders', {})).not.toBe(requestFingerprint('PUT', '/v1/orders', {}));
    expect(requestFingerprint('POST', '/v1/orders', {})).not.toBe(requestFingerprint('POST', '/v1/other', {}));
  });
});
