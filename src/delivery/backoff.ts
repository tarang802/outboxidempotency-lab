export interface BackoffOptions {
  /** Delay ceiling for the first retry. */
  baseMs: number;
  /** No retry waits longer than this. */
  capMs: number;
}

export const DEFAULT_BACKOFF: BackoffOptions = { baseMs: 1_000, capMs: 60 * 60 * 1000 };

/** min(cap, base * 2^(attempt-1)) for attempt >= 1. */
export function backoffCeiling(attempt: number, opts: BackoffOptions): number {
  const exp = Math.min(Math.max(attempt - 1, 0), 52);
  return Math.min(opts.capMs, opts.baseMs * 2 ** exp);
}

/**
 * "Full jitter": a uniform draw from [0, ceiling). Spreads retries from many
 * failed deliveries so a recovering endpoint is not hit by a synchronized wave.
 */
export function fullJitterDelay(attempt: number, opts: BackoffOptions, random: () => number = Math.random): number {
  return Math.floor(random() * backoffCeiling(attempt, opts));
}
