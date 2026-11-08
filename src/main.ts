import { buildApp } from './api/app.js';
import { config } from './config.js';
import { migrate } from './db/migrate.js';
import { createPool } from './db/pool.js';
import { startWorker } from './delivery/worker.js';
import { startRelay } from './relay/relay.js';

// API, relay and delivery workers in one process. Each piece is stateless
// apart from PostgreSQL, so any of them can be run as several copies.
await migrate(config.databaseUrl);
const db = createPool(config.databaseUrl, 40);
const logError = (err: unknown) => console.error(err);

const app = buildApp({ db, logger: true });
const relay = startRelay(db, { pollMs: config.relayPollMs, onError: logError });
const worker = startWorker(db, {
  pollMs: config.workerPollMs,
  concurrency: config.workerConcurrency,
  timeoutMs: config.deliveryTimeoutMs,
  maxAttempts: config.maxAttempts,
  maxAgeMs: config.maxAgeMs,
  onError: logError,
});
await app.listen({ port: config.apiPort, host: '0.0.0.0' });

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.once(signal, async () => {
    await app.close();
    await Promise.all([relay.stop(), worker.stop()]);
    await db.end();
    process.exit(0);
  });
}
