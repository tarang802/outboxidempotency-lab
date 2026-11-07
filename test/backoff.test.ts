import { describe, expect, it } from 'vitest';
import fc from 'fast-check';
import { backoffCeiling, fullJitterDelay } from '../src/delivery/backoff.js';

const opts = { baseMs: 1000, capMs: 60_000 };

describe('exponential backoff with full jitter and a cap', () => {
  it('ceiling doubles per attempt until the cap', () => {
    expect([1, 2, 3, 4, 5, 6, 7, 8].map((a) => backoffCeiling(a, opts))).toEqual([
      1000, 2000, 4000, 8000, 16000, 32000, 60000, 60000,
    ]);
    expect(backoffCeiling(10_000, opts)).toBe(60_000);
  });

  it('property: delay is in [0, ceiling) and never above the cap', () => {
    fc.assert(
      fc.property(fc.integer({ min: 1, max: 1000 }), fc.double({ min: 0, max: 1, maxExcluded: true, noNaN: true }), (attempt, r) => {
        const d = fullJitterDelay(attempt, opts, () => r);
        expect(d).toBeGreaterThanOrEqual(0);
        expect(d).toBeLessThan(Math.max(1, backoffCeiling(attempt, opts)));
        expect(d).toBeLessThanOrEqual(opts.capMs);
      }),
    );
  });

  it('is actually jittered: draws spread across the range', () => {
    const draws = Array.from({ length: 2000 }, () => fullJitterDelay(5, opts));
    const ceiling = backoffCeiling(5, opts);
    expect(Math.min(...draws)).toBeLessThan(ceiling * 0.1);
    expect(Math.max(...draws)).toBeGreaterThan(ceiling * 0.9);
  });
});
