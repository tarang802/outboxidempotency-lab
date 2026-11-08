import type { FastifyInstance } from 'fastify';
import type { Db } from '../db/pool.js';
import { createEndpoint, rotateSecret, type OrderingMode } from '../endpoints.js';
import { tenantOf } from './app.js';

const STATUSES = new Set(['pending', 'delivered', 'failed', 'dead']);

/**
 * Manual replay: back to pending with a fresh retry budget. The event id is
 * unchanged, so receivers that already processed it skip it; the request is
 * re-signed at send time, so it carries a new timestamp.
 */
export async function replayDelivery(
  db: Db,
  tenantId: string,
  deliveryId: number,
): Promise<{ ok: true; delivery: unknown } | { ok: false; status: 404 | 409 }> {
  const { rows } = await db.query(
    `UPDATE deliveries d
     SET status = 'pending', next_attempt_at = now(), replayed_at = now(),
         attempts_before_replay = attempt_count, last_error = NULL, delivered_at = NULL,
         lease_owner = NULL, lease_expires_at = NULL
     FROM endpoints e
     WHERE d.id = $1 AND e.id = d.endpoint_id AND e.tenant_id = $2
       AND d.status IN ('dead', 'delivered')
     RETURNING d.*`,
    [deliveryId, tenantId],
  );
  if (rows[0]) return { ok: true, delivery: rows[0] };
  const exists = await db.query(
    'SELECT 1 FROM deliveries d JOIN endpoints e ON e.id = d.endpoint_id WHERE d.id = $1 AND e.tenant_id = $2',
    [deliveryId, tenantId],
  );
  return { ok: false, status: exists.rowCount ? 409 : 404 };
}

function isHttpUrl(s: unknown): s is string {
  if (typeof s !== 'string') return false;
  try {
    const u = new URL(s);
    return u.protocol === 'http:' || u.protocol === 'https:';
  } catch {
    return false;
  }
}

export function registerWebhookRoutes(app: FastifyInstance, db: Db): void {
  app.post('/v1/endpoints', async (req, reply) => {
    const b = (req.body ?? {}) as Record<string, unknown>;
    if (!isHttpUrl(b.url)) return reply.code(400).send({ error: 'invalid_request', message: 'url must be http(s)' });
    if (!Array.isArray(b.event_types) || b.event_types.length === 0 || !b.event_types.every((t) => typeof t === 'string')) {
      return reply.code(400).send({ error: 'invalid_request', message: 'event_types must be a non-empty string array' });
    }
    const maxConcurrency = b.max_concurrency ?? 4;
    if (typeof maxConcurrency !== 'number' || !Number.isInteger(maxConcurrency) || maxConcurrency < 1 || maxConcurrency > 100) {
      return reply.code(400).send({ error: 'invalid_request', message: 'max_concurrency must be 1-100' });
    }
    const orderingMode = b.ordering_mode ?? 'unordered';
    if (orderingMode !== 'unordered' && orderingMode !== 'ordered') {
      return reply.code(400).send({ error: 'invalid_request', message: 'ordering_mode must be unordered or ordered' });
    }
    const e = await createEndpoint(db, {
      tenantId: tenantOf(req),
      url: b.url,
      eventTypes: b.event_types as string[],
      maxConcurrency,
      orderingMode: orderingMode as OrderingMode,
    });
    // The secret is shown once, at creation.
    return reply.code(201).send({
      id: e.id,
      url: e.url,
      event_types: b.event_types,
      max_concurrency: e.max_concurrency,
      ordering_mode: e.ordering_mode,
      secret: e.secret_current,
    });
  });

  app.post<{ Params: { id: string } }>('/v1/endpoints/:id/rotate-secret', async (req, reply) => {
    const e = await rotateSecret(db, tenantOf(req), req.params.id).catch(() => null);
    if (!e) return reply.code(404).send({ error: 'not_found' });
    return { id: e.id, secret: e.secret_current, previous_secret_valid: true };
  });

  app.get<{ Querystring: { status?: string; endpoint_id?: string; limit?: string } }>(
    '/v1/deliveries',
    async (req, reply) => {
      const { status, endpoint_id } = req.query;
      if (status !== undefined && !STATUSES.has(status)) {
        return reply.code(400).send({ error: 'invalid_request', message: 'unknown status' });
      }
      const limit = Math.min(Math.max(Number(req.query.limit ?? 50) || 50, 1), 500);
      const { rows } = await db.query(
        `SELECT d.id, d.event_id, d.endpoint_id, d.status, d.attempt_count, d.next_attempt_at,
                d.last_error, d.ordering_key, d.created_at, d.delivered_at, d.replayed_at
         FROM deliveries d JOIN endpoints e ON e.id = d.endpoint_id
         WHERE e.tenant_id = $1
           AND ($2::text IS NULL OR d.status = $2)
           AND ($3::uuid IS NULL OR d.endpoint_id = $3)
         ORDER BY d.id DESC
         LIMIT $4`,
        [tenantOf(req), status ?? null, endpoint_id ?? null, limit],
      );
      return { data: rows };
    },
  );

  app.get<{ Params: { id: string } }>('/v1/deliveries/:id', async (req, reply) => {
    const id = Number(req.params.id);
    if (!Number.isSafeInteger(id)) return reply.code(404).send({ error: 'not_found' });
    const { rows } = await db.query(
      `SELECT d.* FROM deliveries d JOIN endpoints e ON e.id = d.endpoint_id WHERE d.id = $1 AND e.tenant_id = $2`,
      [id, tenantOf(req)],
    );
    if (!rows[0]) return reply.code(404).send({ error: 'not_found' });
    const attempts = await db.query(
      'SELECT attempt_no, started_at, duration_ms, http_status, error FROM delivery_attempts WHERE delivery_id = $1 ORDER BY attempt_no',
      [id],
    );
    return { ...rows[0], attempts: attempts.rows };
  });

  app.post<{ Params: { id: string } }>('/v1/deliveries/:id/replay', async (req, reply) => {
    const id = Number(req.params.id);
    if (!Number.isSafeInteger(id)) return reply.code(404).send({ error: 'not_found' });
    const r = await replayDelivery(db, tenantOf(req), id);
    if (r.ok) return reply.code(202).send(r.delivery);
    return reply
      .code(r.status)
      .send(r.status === 404 ? { error: 'not_found' } : { error: 'not_replayable', message: 'only dead or delivered deliveries can be replayed' });
  });
}
