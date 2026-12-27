import pg from 'pg';
import { migrate } from '../../src/db/migrate.js';
import { ADMIN_URL, TEMPLATE_DB, dbUrl } from './urls.js';

async function waitForPostgres(): Promise<void> {
  const deadline = Date.now() + 30_000;
  for (;;) {
    const client = new pg.Client({ connectionString: ADMIN_URL });
    try {
      await client.connect();
      await client.end();
      return;
    } catch (err) {
      await client.end().catch(() => {});
      if (Date.now() > deadline) {
        throw new Error(`PostgreSQL is not reachable at ${ADMIN_URL}. Run "docker compose up -d" first.\n${String(err)}`);
      }
      await new Promise((r) => setTimeout(r, 500));
    }
  }
}

export default async function setup(): Promise<void> {
  await waitForPostgres();
  const admin = new pg.Client({ connectionString: ADMIN_URL });
  await admin.connect();
  try {
    // Leftovers from interrupted runs. Slots first: a database with a logical slot cannot be dropped.
    const slots = await admin.query<{ slot_name: string }>(
      "SELECT slot_name FROM pg_replication_slots WHERE slot_name LIKE 'lab_t_%'",
    );
    for (const { slot_name } of slots.rows) {
      await admin.query('SELECT pg_drop_replication_slot($1)', [slot_name]).catch(() => {});
    }
    const stale = await admin.query<{ datname: string }>(
      "SELECT datname FROM pg_database WHERE datname LIKE 'lab_t_%' OR datname = $1",
      [TEMPLATE_DB],
    );
    for (const { datname } of stale.rows) {
      await admin.query(`DROP DATABASE IF EXISTS "${datname}" WITH (FORCE)`);
    }
    await admin.query(`CREATE DATABASE "${TEMPLATE_DB}"`);
  } finally {
    await admin.end();
  }
  await migrate(dbUrl(TEMPLATE_DB));
}
