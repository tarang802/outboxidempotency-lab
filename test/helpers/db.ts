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

/** A fresh, migrated database cloned from the template. One per test file. */
export async function createTestDb(poolSize = 40): Promise<TestDb> {
  const name = `lab_t_${randomBytes(4).toString('hex')}`;
  const admin = new pg.Client({ connectionString: ADMIN_URL });
  await admin.connect();
  try {
    await admin.query(`CREATE DATABASE "${name}" TEMPLATE "${TEMPLATE_DB}"`);
  } finally {
    await admin.end();
  }
  const url = dbUrl(name);
  const pool = createPool(url, poolSize);
  // Open connections up front: SCRAM auth on a burst of new connections is slow
  // enough to trip short delivery timeouts in the first test.
  await Promise.all(Array.from({ length: Math.min(poolSize, 20) }, () => pool.query('SELECT 1')));
  return {
    name,
    url,
    pool,
    async drop() {
      await pool.end();
      const a = new pg.Client({ connectionString: ADMIN_URL });
      await a.connect();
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
