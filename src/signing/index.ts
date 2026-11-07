import { createHmac, timingSafeEqual } from 'node:crypto';

/**
 * Webhook signatures.
 *
 *   X-Event-Id:   <event id>
 *   X-Timestamp:  <unix seconds>
 *   X-Signature:  v1=<hex hmac>[,v1=<hex hmac>]
 *
 * The HMAC-SHA256 covers `timestamp + "." + rawBody`, so a captured request
 * cannot be replayed later with a fresh timestamp. During a secret rotation the
 * sender signs with both secrets and receivers accept either.
 */

export const HEADER_EVENT_ID = 'x-event-id';
export const HEADER_TIMESTAMP = 'x-timestamp';
export const HEADER_SIGNATURE = 'x-signature';
export const DEFAULT_TOLERANCE_SECONDS = 300;

export function computeSignature(secret: string, timestamp: number | string, rawBody: string | Buffer): string {
  return createHmac('sha256', secret).update(`${timestamp}.`).update(rawBody).digest('hex');
}

export function signatureHeader(secrets: readonly string[], timestamp: number, rawBody: string | Buffer): string {
  return secrets.map((s) => `v1=${computeSignature(s, timestamp, rawBody)}`).join(',');
}

export type SignedHeaders = {
  'x-event-id': string;
  'x-timestamp': string;
  'x-signature': string;
};

export function signRequest(
  eventId: string,
  rawBody: string,
  secrets: readonly string[],
  nowMs = Date.now(),
): SignedHeaders {
  const timestamp = Math.floor(nowMs / 1000);
  return {
    [HEADER_EVENT_ID]: eventId,
    [HEADER_TIMESTAMP]: String(timestamp),
    [HEADER_SIGNATURE]: signatureHeader(secrets, timestamp, rawBody),
  };
}

export type VerifyResult =
  | { ok: true; eventId: string; timestamp: number }
  | { ok: false; reason: 'missing_headers' | 'malformed_timestamp' | 'stale_timestamp' | 'bad_signature' };

type HeaderBag = Record<string, string | string[] | undefined> | Headers;

function header(headers: HeaderBag, name: string): string | undefined {
  if (headers instanceof Headers) return headers.get(name) ?? undefined;
  const direct = headers[name] ?? headers[Object.keys(headers).find((k) => k.toLowerCase() === name) ?? ''];
  return Array.isArray(direct) ? direct[0] : direct;
}

function safeEqualHex(a: string, b: string): boolean {
  const ab = Buffer.from(a, 'utf8');
  const bb = Buffer.from(b, 'utf8');
  // Lengths are public (always 64 for a valid v1 signature).
  return ab.length === bb.length && timingSafeEqual(ab, bb);
}

/**
 * Verifies a webhook. `rawBody` must be the exact bytes received, before any
 * JSON parsing. `secrets` is every secret currently accepted (current and,
 * during rotation, previous). Timestamps further than `toleranceSeconds` from
 * now, in either direction, are rejected.
 */
export function verifySignature(
  rawBody: string | Buffer,
  headers: HeaderBag,
  secrets: readonly string[],
  toleranceSeconds = DEFAULT_TOLERANCE_SECONDS,
  nowMs = Date.now(),
): VerifyResult {
  const eventId = header(headers, HEADER_EVENT_ID);
  const ts = header(headers, HEADER_TIMESTAMP);
  const sig = header(headers, HEADER_SIGNATURE);
  if (!eventId || !ts || !sig) return { ok: false, reason: 'missing_headers' };
  if (!/^\d{1,12}$/.test(ts)) return { ok: false, reason: 'malformed_timestamp' };

  const timestamp = Number(ts);
  if (Math.abs(nowMs / 1000 - timestamp) > toleranceSeconds) return { ok: false, reason: 'stale_timestamp' };

  const candidates = sig
    .split(',')
    .map((p) => p.trim())
    .filter((p) => p.startsWith('v1='))
    .map((p) => p.slice(3));

  let matched = false;
  // Check every pair (no early exit) so timing does not reveal which secret matched.
  for (const secret of secrets) {
    const expected = computeSignature(secret, ts, rawBody);
    for (const c of candidates) {
      if (safeEqualHex(expected, c)) matched = true;
    }
  }
  return matched ? { ok: true, eventId, timestamp } : { ok: false, reason: 'bad_signature' };
}
