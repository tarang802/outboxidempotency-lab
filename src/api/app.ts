import Fastify, { type FastifyInstance, type FastifyReply, type FastifyRequest } from 'fastify';
import { withTx, type Db } from '../db/pool.js';
import { failpoint, isCrash } from '../failpoints.js';
import { IDEMPOTENCY_HEADER, isValidKey, requestFingerprint, runIdempotent } from './idempotency.js';
import { createOrder, parseCreateOrder, type HandlerResult } from './orders.js';
import { registerWebhookRoutes } from './webhooks.js';

export interface AppOptions {
  db: Db;
  logger?: boolean;
}

export function tenantOf(req: FastifyRequest): string {
  const t = req.headers['x-tenant-id'];
  return typeof t === 'string' && t.length > 0 ? t : 'default';
}

/**
 * Simulates the process dying after the transaction committed but before the
 * client saw a response: the socket is torn down with no reply.
 */
export function crashConnection(reply: FastifyReply): void {
  reply.hijack();
  reply.raw.socket?.destroy();
}

export function buildApp(opts: AppOptions): FastifyInstance {
  const app = Fastify({ logger: opts.logger ?? false });
  const { db } = opts;

  app.post('/v1/orders', async (req, reply) => {
    const input = parseCreateOrder(req.body);
    if ('error' in input) return reply.code(400).send({ error: 'invalid_request', message: input.error });
    const tenantId = tenantOf(req);
    const key = req.headers[IDEMPOTENCY_HEADER];

    let result: HandlerResult;
    if (key === undefined) {
      // Plain path: no retry protection. Kept for the overhead comparison.
      result = await withTx(db, (tx) => createOrder(tx, tenantId, input));
    } else {
      if (typeof key !== 'string' || !isValidKey(key)) {
        return reply
          .code(400)
          .send({ error: 'invalid_request', message: 'Idempotency-Key must be 1-255 printable ASCII characters' });
      }
      const r = await runIdempotent(
        db,
        { tenantId, key, fingerprint: requestFingerprint(req.method, req.url, req.body) },
        (tx) => createOrder(tx, tenantId, input),
      );
      if (r.replayed) reply.header('idempotent-replayed', 'true');
      result = r;
    }

    try {
      failpoint('api.after_commit_before_response');
    } catch (err) {
      if (isCrash(err)) return crashConnection(reply);
      throw err;
    }
    return reply.code(result.status).send(result.body);
  });

  registerWebhookRoutes(app, db);

  app.setErrorHandler((err, _req, reply) => {
    if (isCrash(err)) return crashConnection(reply);
    reply.log.error(err);
    return reply.code(500).send({ error: 'internal_error' });
  });

  return app;
}
