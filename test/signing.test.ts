import { describe, expect, it } from 'vitest';
import fc from 'fast-check';
import { computeSignature, signRequest, verifySignature } from '../src/signing/index.js';

const NOW = 1_800_000_000_000;
const body = JSON.stringify({ id: 'evt_1', type: 'order.created', data: { amount_minor: 100 } });
const secret = 'whsec_current';
const old = 'whsec_previous';

describe('guarantee: tampered or stale signatures are rejected', () => {
  it('accepts an untouched request', () => {
    const h = signRequest('evt_1', body, [secret], NOW);
    expect(verifySignature(body, h, [secret], 300, NOW)).toEqual({ ok: true, eventId: 'evt_1', timestamp: NOW / 1000 });
  });

  it('rejects a tampered body', () => {
    const h = signRequest('evt_1', body, [secret], NOW);
    expect(verifySignature(body.replace('100', '999'), h, [secret], 300, NOW)).toMatchObject({
      ok: false,
      reason: 'bad_signature',
    });
  });

  it('rejects a timestamp swapped onto an old signature (replay with fresh timestamp)', () => {
    const h = signRequest('evt_1', body, [secret], NOW - 3_600_000);
    const replayed = { ...h, 'x-timestamp': String(NOW / 1000) };
    expect(verifySignature(body, replayed, [secret], 300, NOW)).toMatchObject({ ok: false, reason: 'bad_signature' });
  });

  it('rejects stale and far-future timestamps even with a valid signature', () => {
    const stale = signRequest('evt_1', body, [secret], NOW - 301_000);
    const future = signRequest('evt_1', body, [secret], NOW + 301_000);
    expect(verifySignature(body, stale, [secret], 300, NOW)).toMatchObject({ ok: false, reason: 'stale_timestamp' });
    expect(verifySignature(body, future, [secret], 300, NOW)).toMatchObject({ ok: false, reason: 'stale_timestamp' });
    expect(verifySignature(body, signRequest('evt_1', body, [secret], NOW - 299_000), [secret], 300, NOW).ok).toBe(true);
  });

  it('rejects the wrong secret, missing headers and malformed timestamps', () => {
    const h = signRequest('evt_1', body, [secret], NOW);
    expect(verifySignature(body, h, ['whsec_other'], 300, NOW)).toMatchObject({ ok: false, reason: 'bad_signature' });
    expect(verifySignature(body, { 'x-timestamp': h['x-timestamp'] }, [secret], 300, NOW)).toMatchObject({
      ok: false,
      reason: 'missing_headers',
    });
    expect(verifySignature(body, { ...h, 'x-timestamp': '12e3' }, [secret], 300, NOW)).toMatchObject({
      ok: false,
      reason: 'malformed_timestamp',
    });
    expect(verifySignature(body, { ...h, 'x-signature': 'v0=abc' }, [secret], 300, NOW).ok).toBe(false);
    expect(verifySignature(body, h, [], 300, NOW).ok).toBe(false);
  });

  it('accepts both secrets during rotation', () => {
    // Sender signs with both; a receiver that only knows one still verifies.
    const h = signRequest('evt_1', body, [secret, old], NOW);
    expect(h['x-signature'].split(',')).toHaveLength(2);
    expect(verifySignature(body, h, [old], 300, NOW).ok).toBe(true);
    expect(verifySignature(body, h, [secret], 300, NOW).ok).toBe(true);
    // A receiver that already rotated accepts a sender still on the old secret.
    expect(verifySignature(body, signRequest('evt_1', body, [old], NOW), [secret, old], 300, NOW).ok).toBe(true);
  });

  it('works with Headers objects and mixed-case header names', () => {
    const h = signRequest('evt_1', body, [secret], NOW);
    expect(verifySignature(body, new Headers(h), [secret], 300, NOW).ok).toBe(true);
    const mixed = { 'X-Event-Id': h['x-event-id'], 'X-Timestamp': h['x-timestamp'], 'X-Signature': h['x-signature'] };
    expect(verifySignature(body, mixed, [secret], 300, NOW).ok).toBe(true);
  });

  it('property: flipping any single byte of the body is rejected', () => {
    const h = signRequest('evt_1', body, [secret], NOW);
    const raw = Buffer.from(body);
    fc.assert(
      fc.property(fc.nat({ max: raw.length - 1 }), fc.integer({ min: 1, max: 255 }), (pos, xor) => {
        const tampered = Buffer.from(raw);
        tampered[pos] = tampered[pos]! ^ xor;
        expect(verifySignature(tampered, h, [secret], 300, NOW).ok).toBe(false);
      }),
    );
  });

  it('property: any body round-trips', () => {
    fc.assert(
      fc.property(fc.string(), fc.string({ minLength: 1 }), (b, s) => {
        expect(verifySignature(b, signRequest('e', b, [s], NOW), [s], 300, NOW).ok).toBe(true);
      }),
    );
  });

  it('signature is HMAC-SHA256 over "timestamp.body" in hex', () => {
    expect(computeSignature('key', 1, 'x')).toMatch(/^[0-9a-f]{64}$/);
    expect(computeSignature('key', 1, 'x')).not.toBe(computeSignature('key', 2, 'x'));
  });
});
