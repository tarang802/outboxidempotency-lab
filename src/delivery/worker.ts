import { randomUUID } from 'node:crypto';
import { withTx, type Db } from '../db/pool.js';
import { failpoint, isCrash } from '../failpoints.js';
import { sleep, startLoop, type Loop } from '../loop.js';
import { signRequest } from '../signing/index.js';
import { DEFAULT_BACKOFF, fullJitterDelay, type BackoffOptions } from './backoff.js';
import { claimFair, claimFifo, sweepExhaustedLeases, type ClaimOptions, type ClaimedDelivery } from './claim.js';

export interface WorkerOptions {
  workerId?: string;
  /** Requests in flight per worker. */
  concurrency?: number;
  pollMs?: number;
  /** Per-request budget, covering connect, headers and the full body. */
  timeoutMs?: number;
  /** Must exceed timeoutMs; a lease that expires is taken over by another worker. */
  leaseMs?: number;
  maxAttempts?: number;
  /** Deliveries older than this go dead on their next failure. */
  maxAgeMs?: number;
  backoff?: BackoffOptions;
  /**
   * Round-robin claiming, per-endpoint concurrency caps and the breaker.
   * Off means oldest-due-first across all endpoints (kept for comparison).
   */
  fairness?: boolean;
  breaker?: BreakerOptions;
  random?: () => number;
  onError?: (err: unknown) => void;
}

export interface BreakerOptions {
  /** Consecutive failed attempts that open the breaker. */
  threshold: number;
  /** How long an open breaker pauses the endpoint before a half-open probe. */
  cooldownMs: number;
}

export const DEFAULT_BREAKER: BreakerOptions = { threshold: 10, cooldownMs: 30_000 };

type Resolved = Required<Omit<WorkerOptions, 'onError'>> & Pick<WorkerOptions, 'onError'>;

function resolve(opts: WorkerOptions): Resolved {
  const timeoutMs = opts.timeoutMs ?? 10_000;
  if (opts.leaseMs !== undefined && opts.leaseMs <= timeoutMs) {
    // Otherwise a slow request outlives its lease and another worker sends it again.
    throw new Error(`leaseMs (${opts.leaseMs}) must be greater than timeoutMs (${timeoutMs})`);
  }
  return {
    workerId: opts.workerId ?? `worker-${randomUUID().slice(0, 8)}`,
    concurrency: opts.concurrency ?? 16,
    pollMs: opts.pollMs ?? 100,
    timeoutMs,
    leaseMs: opts.leaseMs ?? timeoutMs + 5_000,
    maxAttempts: opts.maxAttempts ?? 8,
    maxAgeMs: opts.maxAgeMs ?? 24 * 60 * 60 * 1000,
    backoff: opts.backoff ?? DEFAULT_BACKOFF,
    fairness: opts.fairness ?? true,
    breaker: opts.breaker ?? DEFAULT_BREAKER,
    random: opts.random ?? Math.random,
    onError: opts.onError,
  };
}

export interface SendOutcome {
  ok: boolean;
  httpStatus: number | null;
  error: string | null;
  durationMs: number;
}

export function envelope(d: ClaimedDelivery): string {
  return JSON.stringify({
    id: d.eventId,
    type: d.eventType,
    created_at: d.eventCreatedAt.toISOString(),
    data: d.payload,
  });
}

/** Signs at send time, so every attempt and every replay carries a fresh timestamp. */
export async function send(d: ClaimedDelivery, timeoutMs: number): Promise<SendOutcome> {
  const body = envelope(d);
  const started = performance.now();
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(), timeoutMs);
  try {
    const res = await fetch(d.url, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'user-agent': 'outbox-idempotency-lab/0.1',
        ...signRequest(d.eventId, body, d.secrets),
      },
      body,
      redirect: 'manual',
      signal: ac.signal,
    });
    // Read the whole body under the same deadline: a slow-closing endpoint is a timeout.
    await res.arrayBuffer();
    const ok = res.status >= 200 && res.status < 300;
    const error = ok
      ? null
      : res.status >= 300 && res.status < 400
        ? `redirect ${res.status} not followed`
        : `HTTP ${res.status}`;
    return { ok, httpStatus: res.status, error, durationMs: Math.round(performance.now() - started) };
  } catch (err) {
    const durationMs = Math.round(performance.now() - started);
    if (ac.signal.aborted) return { ok: false, httpStatus: null, error: `timeout after ${timeoutMs}ms`, durationMs };
    const cause = (err as { cause?: { code?: string; message?: string } }).cause;
    return {
      ok: false,
      httpStatus: null,
      error: `connection error: ${cause?.code ?? cause?.message ?? (err as Error).message}`,
      durationMs,
    };
  } finally {
    clearTimeout(timer);
  }
}

/**
 * Records the outcome of one attempt. The update is fenced on (lease_owner,
 * attempt_count): if our lease expired and another worker took the delivery
 * over, only the attempt row is written.
 */
export async function recordOutcome(db: Db, d: ClaimedDelivery, o: SendOutcome, opts: Resolved): Promise<void> {
  await withTx(db, async (tx) => {
    await tx.query('UPDATE delivery_attempts SET duration_ms = $2, http_status = $3, error = $4 WHERE id = $1', [
      d.attemptId,
      o.durationMs,
      o.httpStatus,
      o.error,
    ]);
    if (o.ok) {
      await tx.query(
        `UPDATE deliveries
         SET status = 'delivered', delivered_at = now(), last_error = NULL,
             lease_owner = NULL, lease_expires_at = NULL
         WHERE id = $1 AND lease_owner = $2 AND attempt_count = $3`,
        [d.id, opts.workerId, d.attemptNo],
      );
      if (opts.fairness) {
        await tx.query(
          `UPDATE endpoints SET consecutive_failures = 0, paused_until = NULL
           WHERE id = $1 AND (consecutive_failures <> 0 OR paused_until IS NOT NULL)`,
          [d.endpointId],
        );
      }
      return;
    }
    if (opts.fairness) {
      // Opens at the threshold; every failure while open or half-open re-arms the pause.
      await tx.query(
        `UPDATE endpoints
         SET consecutive_failures = consecutive_failures + 1,
             paused_until = CASE WHEN consecutive_failures + 1 >= $2
                                 THEN now() + make_interval(secs => $3::double precision / 1000)
                                 ELSE paused_until END
         WHERE id = $1`,
        [d.endpointId, opts.breaker.threshold, opts.breaker.cooldownMs],
      );
    }
    const delayMs = fullJitterDelay(d.attemptNo, opts.backoff, opts.random);
    await tx.query(
      `UPDATE deliveries
       SET status = CASE
             WHEN attempt_count - attempts_before_replay >= $4
               OR coalesce(replayed_at, created_at) <= now() - make_interval(secs => $5::double precision / 1000)
             THEN 'dead' ELSE 'failed' END,
           next_attempt_at = now() + make_interval(secs => $6::double precision / 1000),
           last_error = $7, lease_owner = NULL, lease_expires_at = NULL
       WHERE id = $1 AND lease_owner = $2 AND attempt_count = $3`,
      [d.id, opts.workerId, d.attemptNo, opts.maxAttempts, opts.maxAgeMs, delayMs, o.error],
    );
  });
}

async function attempt(db: Db, d: ClaimedDelivery, opts: Resolved): Promise<void> {
  const outcome = await send(d, opts.timeoutMs);
  try {
    // The unavoidable duplicate window: the endpoint has answered, we have not written it down.
    failpoint('delivery.after_response_before_record');
    await recordOutcome(db, d, outcome, opts);
  } catch (err) {
    // A crash abandons the delivery; its lease expires and another worker resends it.
    if (!isCrash(err)) opts.onError?.(err);
  }
}

function claim(db: Db, opts: Resolved, limit: number): Promise<ClaimedDelivery[]> {
  const base: ClaimOptions = { workerId: opts.workerId, limit, leaseMs: opts.leaseMs };
  return opts.fairness ? claimFair(db, { ...base, breakerThreshold: opts.breaker.threshold }) : claimFifo(db, base);
}

const SWEEP_EVERY_MS = 1_000;

/** One sweep, claim, send and record cycle. Returns how many deliveries were attempted. */
export async function deliverDue(db: Db, options: WorkerOptions = {}): Promise<number> {
  const opts = resolve(options);
  await sweepExhaustedLeases(db, opts.maxAttempts);
  const batch = await claim(db, opts, opts.concurrency);
  await Promise.all(batch.map((d) => attempt(db, d, opts)));
  return batch.length;
}

/**
 * Keeps up to `concurrency` requests in flight, claiming as slots free up, so
 * one slow request never holds back the rest of a batch.
 */
export function startWorker(db: Db, options: WorkerOptions = {}): Loop {
  const opts = resolve(options);
  return startLoop(async (signal) => {
    const inflight = new Set<Promise<void>>();
    // Claims serialize on the endpoint row lock, so claiming one slot at a time
    // caps throughput at one claim round trip per delivery. Wait for a quarter
    // of the slots to free up (or for the worker to go idle) and claim those together.
    const minBatch = Math.max(1, Math.floor(opts.concurrency / 4));
    let lastSweep = 0;
    while (!signal.aborted) {
      if (Date.now() - lastSweep >= SWEEP_EVERY_MS) {
        lastSweep = Date.now();
        await sweepExhaustedLeases(db, opts.maxAttempts).catch((err) => opts.onError?.(err));
      }
      const free = opts.concurrency - inflight.size;
      const shouldClaim = free >= minBatch || inflight.size === 0;
      let claimed = 0;
      if (shouldClaim) {
        try {
          const batch = await claim(db, opts, free);
          claimed = batch.length;
          for (const d of batch) {
            const p: Promise<void> = attempt(db, d, opts).finally(() => inflight.delete(p));
            inflight.add(p);
          }
        } catch (err) {
          opts.onError?.(err);
        }
      }
      if (!shouldClaim || claimed === 0) {
        // Wake on the next completion or the poll interval, whichever comes first.
        await Promise.race(inflight.size > 0 ? [sleep(opts.pollMs, signal), ...inflight] : [sleep(opts.pollMs, signal)]);
      }
    }
    await Promise.allSettled(inflight);
  });
}
