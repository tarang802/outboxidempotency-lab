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
  await pool.query(`
    TRUNCATE delivery_attempts, deliveries, subscriptions, endpoints, outbox,
             idempotency_keys, orders, processed_events, receiver_effects
    RESTART IDENTITY CASCADE`);
}

export async function count(pool: Db, sql: string, params: unknown[] = []): Promise<number> {
  const { rows } = await pool.query<{ n: number }>(`SELECT count(*)::int AS n FROM (${sql}) q`, params);
  return rows[0]!.n;
}
