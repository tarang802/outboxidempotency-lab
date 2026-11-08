import type { AddressInfo } from 'node:net';
import Fastify, { type FastifyReply, type FastifyRequest } from 'fastify';
import { processNaively } from '../consumer/baselines.js';
import { processOnce } from '../consumer/processed.js';
import type { Db, Tx } from '../db/pool.js';
import { isCrash } from '../failpoints.js';
import { verifySignature } from '../signing/index.js';

/**
 * A webhook receiver whose misbehaviour is configurable per path, so one
 * process can play many customer endpoints: healthy, flaky, slow, hanging,
 * or answering slowly after doing the work.
 */
export interface Behaviour {
  /** Verify X-Signature against these secrets; skip verification when unset. */
  secrets?: string[];
  /** Probability of answering 500 before doing any work. */
  failureRate?: number;
  /** Probability of doing the work, then answering 500 (the reply is "lost"). */
  failAfterEffectRate?: number;
  /** Fixed latency, or a [min, max] range, before doing anything. */
  latencyMs?: number | [number, number];
  /** Probability of never answering at all. */
  hangRate?: number;
  /** Send status and headers immediately but hold the body this long. */
  slowCloseMs?: number;
  /** Always answer with this status (e.g. 301, 410) instead of doing the work. */
  status?: number;
  /** How the effect is deduplicated. Default: transactional processed_events. */
  dedupe?: 'transactional' | 'naive' | 'none';
}

export interface EndpointStats {
  requests: number;
  rejectedSignatures: number;
  /** Events that passed the failure gate at least once. */
  acceptedEvents: number;
  /** Arrivals of an event after it had already been accepted. */
  duplicateDeliveries: number;
  /** Duplicates the dedupe table turned away. */
  dedupedSkips: number;
  statuses: Record<number, number>;
  inFlight: number;
  /** Highest number of requests this endpoint was handling at once. */
  maxInFlight: number;
}

export interface Receiver {
  url: string;
  port: number;
  urlFor(name: string): string;
  configure(name: string, b: Behaviour): void;
  stats(name: string): EndpointStats;
  /** Event ids in arrival order (every verified arrival, duplicates included). */
  arrivals(name: string): string[];
  reset(): void;
  close(): Promise<void>;
}

export interface ReceiverOptions {
  db: Db;
  port?: number;
  host?: string;
  /** Consumer name prefix in processed_events / receiver_effects. */
  consumerPrefix?: string;
  random?: () => number;
}

interface State {
  behaviour: Behaviour;
  stats: EndpointStats;
  accepted: Set<string>;
  arrivals: string[];
}

function emptyStats(): EndpointStats {
  return {
    requests: 0,
    rejectedSignatures: 0,
    acceptedEvents: 0,
    duplicateDeliveries: 0,
    dedupedSkips: 0,
    statuses: {},
    inFlight: 0,
    maxInFlight: 0,
  };
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export async function startReceiver(opts: ReceiverOptions): Promise<Receiver> {
  const { db } = opts;
  const prefix = opts.consumerPrefix ?? 'receiver';
  const random = opts.random ?? Math.random;
  const states = new Map<string, State>();

  const state = (name: string): State => {
    let s = states.get(name);
    if (!s) {
      s = { behaviour: {}, stats: emptyStats(), accepted: new Set(), arrivals: [] };
      states.set(name, s);
    }
    return s;
  };

  const app = Fastify({ logger: false });
  app.addContentTypeParser('application/json', { parseAs: 'string' }, (_req, body, done) => done(null, body));

  const answer = (reply: FastifyReply, s: State, status: number, body: unknown) => {
    s.stats.statuses[status] = (s.stats.statuses[status] ?? 0) + 1;
    return reply.code(status).send(body);
  };

  app.post<{ Params: { name: string } }>('/hooks/:name', async (req: FastifyRequest<{ Params: { name: string } }>, reply) => {
    const s = state(req.params.name);
    const b = s.behaviour;
    s.stats.requests += 1;
    s.stats.inFlight += 1;
    s.stats.maxInFlight = Math.max(s.stats.maxInFlight, s.stats.inFlight);
    // Counts until the client is gone, whether we answered, hung or slow-closed.
    reply.raw.once('close', () => {
      s.stats.inFlight -= 1;
    });
    const raw = typeof req.body === 'string' ? req.body : '';

    let eventId = String(req.headers['x-event-id'] ?? '');
    if (b.secrets) {
      const v = verifySignature(raw, req.headers, b.secrets);
      if (!v.ok) {
        s.stats.rejectedSignatures += 1;
        return answer(reply, s, 401, { error: v.reason });
      }
      eventId = v.eventId;
    }
    s.arrivals.push(eventId);

    if (b.latencyMs !== undefined) {
      const [lo, hi] = Array.isArray(b.latencyMs) ? b.latencyMs : [b.latencyMs, b.latencyMs];
      await sleep(lo + random() * (hi - lo));
    }
    if (b.hangRate && random() < b.hangRate) {
      reply.hijack();
      await new Promise<void>((resolve) => req.raw.once('close', () => resolve()));
      return;
    }
    if (b.status !== undefined) return answer(reply, s, b.status, { forced: true });
    if (b.failureRate && random() < b.failureRate) return answer(reply, s, 500, { error: 'simulated failure' });

    if (s.accepted.has(eventId)) s.stats.duplicateDeliveries += 1;
    else {
      s.accepted.add(eventId);
      s.stats.acceptedEvents += 1;
    }

    const consumer = `${prefix}:${req.params.name}`;
    const effect = async (tx: Tx) => {
      await tx.query('INSERT INTO receiver_effects (consumer, event_id) VALUES ($1, $2)', [consumer, eventId]);
    };
    try {
      const mode = b.dedupe ?? 'transactional';
      const outcome =
        mode === 'transactional'
          ? await processOnce(db, consumer, eventId, effect)
          : mode === 'naive'
            ? await processNaively(db, consumer, eventId, effect)
            : (await db.query('INSERT INTO receiver_effects (consumer, event_id) VALUES ($1, $2)', [consumer, eventId]),
              'processed' as const);
      if (outcome === 'duplicate') s.stats.dedupedSkips += 1;
    } catch (err) {
      // The consumer "crashed" mid-processing: no reply at all.
      if (isCrash(err)) {
        reply.hijack();
        req.raw.socket.destroy();
        return;
      }
      throw err;
    }

    if (b.failAfterEffectRate && random() < b.failAfterEffectRate) {
      return answer(reply, s, 500, { error: 'simulated failure after effect' });
    }

    if (b.slowCloseMs) {
      s.stats.statuses[200] = (s.stats.statuses[200] ?? 0) + 1;
      reply.hijack();
      const res = reply.raw;
      res.writeHead(200, { 'content-type': 'application/json' });
      res.write('{"ok":');
      await sleep(b.slowCloseMs);
      if (!res.destroyed) res.end('true}');
      return;
    }
    return answer(reply, s, 200, { ok: true });
  });

  // Control plane for running the simulator as its own process.
  app.put<{ Params: { name: string }; Body: string }>('/__config/:name', async (req) => {
    state(req.params.name).behaviour = JSON.parse(req.body) as Behaviour;
    return { ok: true };
  });
  app.get<{ Params: { name: string } }>('/__stats/:name', async (req) => state(req.params.name).stats);

  await app.listen({ port: opts.port ?? 0, host: opts.host ?? '127.0.0.1' });
  const { port } = app.server.address() as AddressInfo;
  const host = opts.host && opts.host !== '0.0.0.0' ? opts.host : '127.0.0.1';
  const url = `http://${host}:${port}`;

  return {
    url,
    port,
    urlFor: (name) => `${url}/hooks/${name}`,
    configure: (name, b) => {
      state(name).behaviour = b;
    },
    stats: (name) => state(name).stats,
    arrivals: (name) => [...state(name).arrivals],
    reset: () => states.clear(),
    close: async () => {
      // Hanging handlers hold sockets open; do not wait for them.
      app.server.closeAllConnections();
      await app.close();
    },
  };
}
