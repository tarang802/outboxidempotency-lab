import { config } from '../config.js';
import { createPool } from '../db/pool.js';
import { startReceiver, type Behaviour } from './simulator.js';

// Default behaviour for every path, from the environment. Per-path overrides:
//   curl -X PUT localhost:4000/__config/flaky -H 'content-type: application/json' -d '{"failureRate":0.5}'
const defaults: Behaviour = {
  failureRate: Number(process.env.FAILURE_RATE ?? 0),
  failAfterEffectRate: Number(process.env.FAIL_AFTER_EFFECT_RATE ?? 0),
  hangRate: Number(process.env.HANG_RATE ?? 0),
  ...(process.env.LATENCY_MS ? { latencyMs: Number(process.env.LATENCY_MS) } : {}),
  ...(process.env.SLOW_CLOSE_MS ? { slowCloseMs: Number(process.env.SLOW_CLOSE_MS) } : {}),
  ...(process.env.SECRETS ? { secrets: process.env.SECRETS.split(',') } : {}),
};

const db = createPool(config.databaseUrl, 20);
const receiver = await startReceiver({ db, port: config.receiverPort, host: '0.0.0.0' });
for (const name of (process.env.ENDPOINTS ?? 'default').split(',')) receiver.configure(name, defaults);
console.log(`receiver simulator listening on ${receiver.url}/hooks/<name>`);
