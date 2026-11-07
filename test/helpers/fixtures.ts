import { createOrder } from '../../src/api/orders.js';
import { withTx, type Db } from '../../src/db/pool.js';

let n = 0;

/** Inserts orders (and so order.created events) directly, bypassing HTTP. */
export async function seedOrders(
  db: Db,
  howMany: number,
  opts: { tenantId?: string; customerId?: (i: number) => string } = {},
): Promise<void> {
  for (let i = 0; i < howMany; i++) {
    await withTx(db, (tx) =>
      createOrder(tx, opts.tenantId ?? 'default', {
        customer_id: opts.customerId ? opts.customerId(i) : `cus_${++n}`,
        amount_minor: 100 + i,
        currency: 'INR',
      }),
    );
  }
}
