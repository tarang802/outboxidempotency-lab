# outbox-idempotency-lab

An order service and a webhook delivery platform, built to prove three delivery guarantees by crashing every step:

1. **Retried API requests are safe.** A retried `POST /v1/orders` creates one order and returns the same response, byte for byte (Stripe-style idempotency keys).
2. **Events are never lost or invented.** Every committed order yields exactly one event; a rolled-back order yields none (transactional outbox).
3. **Webhook delivery survives bad endpoints.** Endpoints that fail, hang or answer slowly get every event at least once, or the delivery lands in `dead` with a full attempt record. Duplicates carry the same event ID, so receivers can drop them.

TypeScript on Node 20+, PostgreSQL 16 as the only stateful dependency. No Kafka, RabbitMQ or BullMQ. The idempotency layer, relay, scheduler, delivery worker and signing library are all written here.

## The example

A customer submits an order and their connection drops before the response arrives. They retry. The order must exist once, the retry must return the same response, and one `order.created` event must reach the customer's webhook endpoint, which is down for ten minutes. If the delivery worker crashes after the endpoint answered but before recording it, the event may arrive twice. The duplicate carries the same event ID, so the receiver ignores it.

## Guarantees, one test each

| Guarantee | Test |
|---|---|
| An order and its event commit together or not at all | [test/atomicity.test.ts](test/atomicity.test.ts) |
| One key with one request produces one order and identical responses (including 50 parallel clients) | [test/idempotency.test.ts](test/idempotency.test.ts) |
| One key with a different request is rejected (422) | [test/idempotency.test.ts](test/idempotency.test.ts) |
| Every event is delivered at least once or reaches `dead` with a full attempt record | [test/delivery.test.ts](test/delivery.test.ts) |
| Duplicate deliveries carry the same event ID | [test/delivery.test.ts](test/delivery.test.ts) |
| Tampered or stale signatures are rejected | [test/signing.test.ts](test/signing.test.ts) |
| A dead endpoint does not delay healthy endpoints beyond the configured bound | [test/fairness.test.ts](test/fairness.test.ts) |

Supporting tests cover relay fan-out atomicity and concurrent relays ([relay](test/relay.test.ts)), the breaker, concurrency caps and round-robin claiming ([fairness](test/fairness.test.ts)), ordering modes ([ordering](test/ordering.test.ts)), consumer dedupe ([consumer](test/consumer.test.ts)), the HTTP API and replay ([api](test/api.test.ts)), the logical-decoding relay ([logical-relay](test/logical-relay.test.ts)) and a payment-webhook case study ([payment-webhooks](test/payment-webhooks.test.ts)). Property tests use fast-check.

## Crash matrix

Produced by `make test-failure` (or `npm run test:failure`), from [test/crash-matrix.test.ts](test/crash-matrix.test.ts). Each row crashes one step many times, using in-process failpoints and, where marked, real connections cut by Toxiproxy. Each step also runs the common naive way, to show what each mechanism buys.

| Crash point | System | Injected | Events lost | Duplicate deliveries | Double effects |
|---|---|---|---:|---:|---:|
| after commit, before response | idempotency key | 50 failpoint crashes | 0 | 0 | 0 |
| after commit, before response | baseline: no key | 50 failpoint crashes | 0 | 0 | 50 |
| after commit, before response | idempotency key | 53 Toxiproxy response cuts | 0 | 0 | 0 |
| during fan-out | atomic relay | 26 failpoint crashes | 0 | 0 | 0 |
| during fan-out | baseline: send, then mark | 48 failpoint crashes | 0 | 48 | 0 |
| after endpoint replied, before recording | event id + dedupe | 27 failpoint crashes | 0 | 27 | 0 |
| after endpoint replied, before recording | baseline: no consumer dedupe | 22 failpoint crashes | 0 | 22 | 22 |
| after endpoint replied, before recording | event id + dedupe | 22 Toxiproxy reply cuts | 0 | 22 | 0 |
| consumer after effect, before dedupe | same transaction | 14 failpoint crashes | 0 | 14 | 0 |
| consumer after effect, before dedupe | baseline: separate commits | 22 failpoint crashes | 0 | 22 | 22 |

The duplicate window between an endpoint's reply and the worker recording it cannot be closed. It is made harmless instead: stable event IDs plus a consumer dedupe table written in the same transaction as the effect.

## Architecture

```
client --POST /v1/orders + Idempotency-Key--> API, one transaction:
          insert idempotency key -> insert order -> insert outbox event -> store response -> commit
                                        |
Relay: claim unpublished outbox rows (FOR UPDATE SKIP LOCKED), insert one delivery per
       subscribed endpoint, mark published -- one transaction
                                        |
Delivery workers: claim due deliveries fairly (lease) -> POST signed payload -> record attempt
       2xx: delivered | otherwise: retry with backoff | exhausted: dead
                                        |
Receiver: verify signature, insert (consumer, event_id) into processed_events in the
          same transaction as the work
```

### Core rules

1. **Idempotency.** The fingerprint hashes method, path and canonical JSON body (keys sorted, so key order doesn't matter). In one transaction: insert the key row, do the work, write the outbox event, store the response, commit. The primary key on `(tenant_id, key)` is the lock: a concurrent request with the same key blocks on it until the first commits, then returns the stored response. Same key with a different fingerprint returns 422. A crash before commit rolls everything back, so the retry re-executes; a crash after commit leaves the stored response. The stored response is what PostgreSQL returns from `jsonb`, so the first response and every replay are identical.
2. **Outbox.** `appendEvent` takes a transaction, not a pool. An event can only be written alongside the business change, and nothing else publishes.
3. **Relay.** `FOR UPDATE SKIP LOCKED` gives concurrent relays disjoint batches. Inserting deliveries and setting `published_at` share one transaction, so fan-out is atomic. `UNIQUE (event_id, endpoint_id)` makes a re-run a no-op.
4. **Delivery.** Workers lease deliveries (`lease_owner`, `lease_expires_at`), send with a deadline that covers the full response body, treat only 2xx as success (redirects and timeouts are failures), and record every attempt. Recording is fenced on `(lease_owner, attempt_count)`, so a worker whose lease was taken over cannot overwrite the new owner. An attempt row with no outcome is marked "worker lost before recording the result" when the delivery is next claimed.
5. **Retries.** Exponential backoff with full jitter and a cap. A delivery goes `dead` after the maximum attempts or maximum age. Manual replay resets the retry budget, keeps the event ID, and re-signs at send time, so the request carries a new timestamp.
6. **Fairness.** Round-robin claiming across endpoints (least recently claimed first, one delivery per endpoint per round), a per-endpoint concurrency cap enforced across workers by locking the endpoint row while counting, and a breaker that pauses an endpoint after consecutive failures and then allows a single half-open probe.
7. **Ordering.** Unordered by default. An endpoint in `ordered` mode gets one in-flight delivery per `ordering_key`; later events wait behind earlier ones. A dead delivery stops blocking its key.
8. **Signatures.** HMAC-SHA256 over `timestamp + "." + rawBody`, compared in constant time. Stale or far-future timestamps are rejected. During a rotation the sender signs with both secrets and receivers accept either.
9. **Consumer.** Insert `(consumer, event_id)` into `processed_events` in the same transaction as the effect. If the row already exists, skip and answer 2xx.

## Quick start

```bash
docker compose up -d --wait   # PostgreSQL 16 (wal_level=logical) and Toxiproxy
npm install
npm test                      # every test, about 4-6 minutes
npm run test:failure          # regenerates results/crash-matrix.md
```

Run the service (API, relay and workers in one process) and the receiver simulator:

```bash
npm start                                   # API on :3000
ENDPOINTS=shop FAILURE_RATE=0.3 npm run receiver   # simulator on :4000
```

```bash
curl -s localhost:3000/v1/endpoints -H 'content-type: application/json' \
  -d '{"url":"http://localhost:4000/hooks/shop","event_types":["order.created"]}'
curl -s localhost:3000/v1/orders -H 'content-type: application/json' -H 'Idempotency-Key: 7f9c' \
  -d '{"customer_id":"cus_1","amount_minor":49900,"currency":"INR"}'
curl -s 'localhost:3000/v1/deliveries?status=dead'
```

## API

| Method | Path | Notes |
|---|---|---|
| `POST` | `/v1/orders` | Header `Idempotency-Key` (optional, 1-255 printable ASCII). Replays carry `Idempotent-Replayed: true`. 422 on key reuse with a different body. |
| `POST` | `/v1/endpoints` | `{url, event_types, max_concurrency?, ordering_mode?}`. Returns the signing secret once. |
| `POST` | `/v1/endpoints/:id/rotate-secret` | New secret; the previous one stays valid. |
| `GET` | `/v1/deliveries?status=&endpoint_id=&limit=` | `status` is `pending`, `delivered`, `failed` or `dead`. |
| `GET` | `/v1/deliveries/:id` | Includes the attempt log. |
| `POST` | `/v1/deliveries/:id/replay` | Dead or delivered only. Same event ID, new timestamp, fresh retry budget. |

Requests are scoped by the `X-Tenant-Id` header (default `default`), a stand-in for real authentication.

Webhook requests carry `X-Event-Id`, `X-Timestamp` and `X-Signature: v1=<hex>[,v1=<hex>]`. To verify one on the receiving side:

```ts
import { verifySignature } from './src/signing/index.js';

const result = verifySignature(rawBody, request.headers, [currentSecret, previousSecret], 300);
if (!result.ok) return reply.code(401).send({ error: result.reason });
```

## Experiments

Run with `make experiments`, or one at a time with `npm run exp:<name>`. Each writes `results/<name>.md`.

One run each, in a `node:20-alpine` container on the same Docker network as PostgreSQL, on a 16-CPU Windows 11 machine that was also running unrelated containers (the five shorter reports record the load average). Compare rows within a table; the absolute numbers belong to this machine, and small differences are noise.

**10,000 events at set failure rates** ([results/load.md](results/load.md)). Every event was delivered at every rate and none went dead. The delays at 10% and 30% are mostly backlog: events arrive at about 100/s, close to what this setup can deliver, so retries build a queue. They are not the cost of one retry.

| Failure rate | Delivered | Dead | Success | Attempts / event | Duplicates | Time to drain | p50 delay | p99 delay |
|---|---|---|---|---|---|---|---|---|
| 0% | 10000 | 0 | 100.00% | 1.000 | 0 | 138605 ms | 132 ms | 5809 ms |
| 10% | 10000 | 0 | 100.00% | 1.125 | 103 | 138879 ms | 1797 ms | 56872 ms |
| 30% | 10000 | 0 | 100.00% | 1.476 | 323 | 217246 ms | 55887 ms | 160414 ms |

**Polling interval** ([results/polling.md](results/polling.md)). Median delay follows the interval, and shorter intervals cost CPU and commits.

| Poll interval | p50 delay | p99 delay | CPU ms / s | Commits / s |
|---|---|---|---|---|
| 10 ms | 53 ms | 111 ms | 559 | 172 |
| 50 ms | 92 ms | 193 ms | 359 | 109 |
| 200 ms | 245 ms | 426 ms | 193 | 73 |
| 1000 ms | 1051 ms | 1947 ms | 185 | 57 |

**Fair scheduling** ([results/fairness.md](results/fairness.md)). With endpoints that never answer, healthy endpoints keep roughly their baseline delay under fair scheduling. With oldest-first claiming they wait behind the timeouts. "Fair" is round-robin claiming, caps and the breaker together.

| Hanging endpoints | Scheduling | Healthy drained in | Healthy p50 | Healthy p99 |
|---|---|---|---|---|
| 0 | fair | 7366 ms | 4165 ms | 7381 ms |
| 1 | fair | 7732 ms | 4031 ms | 7753 ms |
| 1 | off | 31218 ms | 15453 ms | 31257 ms |
| 2 | fair | 8181 ms | 5237 ms | 8191 ms |
| 2 | off | 60119 ms | 29755 ms | 59914 ms |

**Ordered versus unordered** ([results/ordering.md](results/ordering.md)). Ordering costs little while deliveries succeed. At 30% failures a retrying event holds back everything behind it on the same key, and the tail grows. At 10% the ordered p99 came out lower, which one run cannot distinguish from noise.

| Failure rate | Mode | Drained in | p50 delay | p99 delay |
|---|---|---|---|---|
| 0% | unordered | 2563 ms | 90 ms | 285 ms |
| 0% | ordered | 2593 ms | 112 ms | 204 ms |
| 10% | unordered | 3904 ms | 239 ms | 1368 ms |
| 10% | ordered | 3209 ms | 445 ms | 891 ms |
| 30% | unordered | 4423 ms | 399 ms | 1533 ms |
| 30% | ordered | 8463 ms | 591 ms | 5695 ms |

**Idempotency overhead** ([results/idempotency.md](results/idempotency.md)). A key adds two writes to the order's transaction.

| Clients | Path | p50 | p99 | Requests / s |
|---|---|---|---|---|
| 1 | plain | 11 ms | 47 ms | 70 |
| 1 | with key | 14 ms | 101 ms | 57 |
| 16 | plain | 75 ms | 207 ms | 188 |
| 16 | with key | 89 ms | 229 ms | 166 |
| 16 | replay (stored response) | 65 ms | 147 ms | 230 |

**Stalled replication slot** ([results/wal.md](results/wal.md)). With the logical relay stopped for 6,000 orders, the slot pinned 4.7 MB of WAL (about 0.8 KB per order), growing linearly. The relay caught up in 1.8 s after a restart.

## Case study: payment webhooks

[examples/payment-webhooks](examples/payment-webhooks) applies the consumer side to a Razorpay-style handler: the provider signs the raw body, identifies events by ID and retries anything that is not a 2xx. A fake provider redelivers, fires duplicates concurrently and hits a handler that crashes mid-transaction, and every wallet is still credited exactly once.

## Logical-decoding relay

[src/relay/logical.ts](src/relay/logical.ts) is an alternative to polling. It reads committed outbox inserts from a replication slot (`test_decoding`), fans them out in one transaction, then advances the slot. A rolled-back order is never decoded. A crash before the slot advances replays the same changes, and the idempotent fan-out adds nothing. The cost is operational: a stalled slot pins WAL without limit (see the WAL experiment). Alert on `pg_replication_slots`, set `max_slot_wal_keep_size`, and keep the polling relay as a fallback; the two can run side by side.

## Limitations

- Work outside the database (a payment call, an email) is not covered by the idempotency transaction. It needs a persisted in-progress state and its own idempotency key with the third party.
- The three-step payment saga with compensation is not implemented.
- `X-Tenant-Id` stands in for authentication.
- The BullMQ baseline experiment is not included.

## Layout

```
src/api/          orders, idempotency, endpoints/deliveries API
src/outbox.ts     appendEvent: the only way an event is written
src/relay/        polling relay (SKIP LOCKED) and logical-decoding relay
src/delivery/     claiming (fair and FIFO), worker, backoff
src/signing/      sign and verifySignature
src/consumer/     processOnce (processed_events) and the naive baseline
src/receiver/     receiver simulator: failure rate, latency, hangs, slow-close
src/failpoints.ts named crash points
examples/         payment-webhook case study
experiments/      load, polling, fairness, ordering, idempotency overhead, WAL
test/             guarantees, crash matrix, supporting tests
```
