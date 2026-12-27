import { randomBytes } from 'node:crypto';
import pg from 'pg';
import { createPool, type Db } from '../../src/db/pool.js';
import { ADMIN_URL, TEMPLATE_DB, dbUrl } from './urls.js';

export interface TestDb {
  name: string;
  url: string;
  pool: Db;
  drop(): Promise<void>;
}

/**
 * An admin connection. Docker Desktop's port forwarding occasionally accepts a
 * connection and then stalls it for 30 s, so give up early and dial again.
 */
export async function connectAdmin(): Promise<pg.Client> {
  for (let tries = 1; ; tries++) {
    const client = new pg.Client({ connectionString: ADMIN_URL, connectionTimeoutMillis: 5_000 });
    client.on('error', () => {});
    try {
      await client.connect();
      return client;
    } catch (err) {
      await client.end().catch(() => {});
      if (tries === 5) throw err;
    }
  }
}

/**
 * Open connections up front: SCRAM auth on a burst of new connections is slow
 * enough to trip short delivery timeouts in the first test. Retries a stalled
 * connection for the same reason as connectAdmin.
 */
async function warm(pool: Db, target: number): Promise<void> {
  const held: pg.PoolClient[] = [];
  let resets = 0;
  try {
    while (held.length < target) {
      const opened = await Promise.allSettled(Array.from({ length: target - held.length }, () => pool.connect()));
      for (const o of opened) if (o.status === 'fulfilled') held.push(o.value);
      for (const o of opened) {
        if (o.status === 'rejected' && (o.reason?.code !== 'ECONNRESET' || ++resets > 5)) throw o.reason;
      }
    }
  } finally {
    for (const c of held) c.release();
  }
}

/** A fresh, migrated database cloned from the template. One per test file. */
export async function createTestDb(poolSize = 40): Promise<TestDb> {
  const name = `lab_t_${randomBytes(4).toString('hex')}`;
  const admin = await connectAdmin();
  try {
    await admin.query(`CREATE DATABASE "${name}" TEMPLATE "${TEMPLATE_DB}"`);
  } finally {
    await admin.end();
  }
  const url = dbUrl(name);
  const pool = createPool(url, poolSize);
  await warm(pool, Math.min(poolSize, 20));
  return {
    name,
    url,
    pool,
    async drop() {
      await pool.end();
      const a = await connectAdmin();
      try {
        await a.query(`DROP DATABASE IF EXISTS "${name}" WITH (FORCE)`);
      } finally {
        await a.end();
      }
    },
  };
}

export async function truncateAll(pool: Db): Promise<void> {
  // DELETE beats TRUNCATE on tables this small.
  await pool.query(`
    DELETE FROM delivery_attempts; DELETE FROM deliveries; DELETE FROM subscriptions;
    DELETE FROM endpoints; DELETE FROM outbox; DELETE FROM idempotency_keys;
    DELETE FROM orders; DELETE FROM processed_events; DELETE FROM receiver_effects;`);
}

export async function count(pool: Db, sql: string, params: unknown[] = []): Promise<number> {
  const { rows } = await pool.query<{ n: number }>(`SELECT count(*)::int AS n FROM (${sql}) q`, params);
  return rows[0]!.n;
}
