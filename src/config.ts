function env(name: string, fallback: string): string {
  return process.env[name] ?? fallback;
}

function envInt(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined) return fallback;
  const n = Number(raw);
  if (!Number.isFinite(n)) throw new Error(`${name} must be a number, got ${raw}`);
  return n;
}

export const config = {
  databaseUrl: env('DATABASE_URL', 'postgres://lab:lab@localhost:55432/lab'),
  apiPort: envInt('API_PORT', 3000),
  receiverPort: envInt('RECEIVER_PORT', 4000),
  relayPollMs: envInt('RELAY_POLL_MS', 100),
  workerPollMs: envInt('WORKER_POLL_MS', 100),
  workerConcurrency: envInt('WORKER_CONCURRENCY', 32),
  deliveryTimeoutMs: envInt('DELIVERY_TIMEOUT_MS', 10_000),
  maxAttempts: envInt('MAX_ATTEMPTS', 8),
  maxAgeMs: envInt('MAX_AGE_MS', 24 * 60 * 60 * 1000),
  toxiproxyUrl: env('TOXIPROXY_URL', 'http://localhost:8474'),
};
