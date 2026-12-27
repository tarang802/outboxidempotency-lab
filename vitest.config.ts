import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    globalSetup: ['./test/helpers/global-setup.ts'],
    include: ['test/**/*.test.ts'],
    testTimeout: 60_000,
    hookTimeout: 120_000,
    pool: 'forks',
    // Timing-sensitive tests (fairness, ordering) are measured, so keep files from fighting for CPU.
    fileParallelism: false,
  },
});
