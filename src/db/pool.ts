import pg from 'pg';

// int8 columns (counts, identity ids) as numbers; every value we store fits in 2^53.
pg.types.setTypeParser(20, (v) => Number(v));

export type Db = pg.Pool;
export type Tx = pg.PoolClient;

export function createPool(connectionString: string, max = 20): Db {
  const pool = new pg.Pool({ connectionString, max });
  // An idle client losing its connection (e.g. a Toxiproxy reset) must not crash the process.
  pool.on('error', () => {});
  return pool;
}

/**
 * Runs `fn` inside BEGIN/COMMIT. Any throw rolls back, which is exactly what
 * PostgreSQL does when the process dies mid-transaction, so injected crashes
 * behave like real ones.
 */
export async function withTx<T>(db: Db, fn: (tx: Tx) => Promise<T>): Promise<T> {
  const client = await db.connect();
  let broken = false;
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch {
      broken = true;
    }
    throw err;
  } finally {
    client.release(broken);
  }
}
