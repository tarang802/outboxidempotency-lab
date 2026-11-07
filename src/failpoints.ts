/**
 * Named crash points. Production code calls `failpoint(name)` at the exact
 * places where a process death matters; tests arm them. Disarmed, a failpoint
 * is one Map lookup.
 */

export class CrashError extends Error {
  constructor(readonly point: string) {
    super(`crash injected at ${point}`);
    this.name = 'CrashError';
  }
}

export type FailpointName =
  | 'api.before_commit'
  | 'api.after_commit_before_response'
  | 'relay.during_fanout'
  | 'delivery.after_response_before_record'
  | 'consumer.after_effect_before_dedupe';

interface Armed {
  remaining: number;
  probability: number;
}

const armed = new Map<string, Armed>();
const hits = new Map<string, number>();

export const failpoints = {
  /** Crash the next `times` calls (default 1) with the given probability (default 1). */
  arm(name: FailpointName, opts: { times?: number; probability?: number } = {}): void {
    armed.set(name, { remaining: opts.times ?? 1, probability: opts.probability ?? 1 });
  },
  disarm(name: FailpointName): void {
    armed.delete(name);
  },
  reset(): void {
    armed.clear();
    hits.clear();
  },
  /** How many times the failpoint actually crashed. */
  hits(name: FailpointName): number {
    return hits.get(name) ?? 0;
  },
};

export function failpoint(name: FailpointName): void {
  const a = armed.get(name);
  if (!a) return;
  if (a.probability < 1 && Math.random() >= a.probability) return;
  a.remaining -= 1;
  if (a.remaining <= 0) armed.delete(name);
  hits.set(name, (hits.get(name) ?? 0) + 1);
  throw new CrashError(name);
}

export function isCrash(err: unknown): err is CrashError {
  return err instanceof CrashError;
}
