-- Orders service ------------------------------------------------------------

CREATE TABLE orders (
  id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id    text NOT NULL,
  customer_id  text NOT NULL,
  amount_minor bigint NOT NULL CHECK (amount_minor > 0),
  currency     char(3) NOT NULL,
  status       text NOT NULL DEFAULT 'created',
  created_at   timestamptz NOT NULL DEFAULT now()
);

-- The primary key is the lock: a second request with the same key blocks on
-- this index until the first transaction commits or rolls back.
CREATE TABLE idempotency_keys (
  tenant_id           text NOT NULL,
  key                 text NOT NULL,
  request_fingerprint text NOT NULL,
  response_status     integer,
  response_body       jsonb,
  created_at          timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, key)
);
CREATE INDEX idempotency_keys_created_at_idx ON idempotency_keys (created_at);

-- Written in the same transaction as the business row. Nothing else publishes.
CREATE TABLE outbox (
  id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant_id      text NOT NULL,
  aggregate_type text NOT NULL,
  aggregate_id   text NOT NULL,
  event_type     text NOT NULL,
  event_id       uuid NOT NULL UNIQUE,
  ordering_key   text,
  payload        jsonb NOT NULL,
  created_at     timestamptz NOT NULL DEFAULT now(),
  published_at   timestamptz
);
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;

-- Webhook platform -----------------------------------------------------------

CREATE TABLE endpoints (
  id                   uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id            text NOT NULL,
  url                  text NOT NULL,
  secret_current       text NOT NULL,
  secret_previous      text,
  status               text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'disabled')),
  max_concurrency      integer NOT NULL DEFAULT 4 CHECK (max_concurrency > 0),
  ordering_mode        text NOT NULL DEFAULT 'unordered' CHECK (ordering_mode IN ('unordered', 'ordered')),
  -- circuit breaker state
  consecutive_failures integer NOT NULL DEFAULT 0,
  paused_until         timestamptz,
  -- round-robin cursor for the scheduler
  last_claimed_at      timestamptz,
  created_at           timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX endpoints_tenant_idx ON endpoints (tenant_id);

CREATE TABLE subscriptions (
  endpoint_id uuid NOT NULL REFERENCES endpoints (id) ON DELETE CASCADE,
  event_type  text NOT NULL,
  PRIMARY KEY (endpoint_id, event_type)
);
CREATE INDEX subscriptions_event_type_idx ON subscriptions (event_type);

CREATE TABLE deliveries (
  id                    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  event_id              uuid NOT NULL REFERENCES outbox (event_id),
  outbox_id             bigint NOT NULL,
  endpoint_id           uuid NOT NULL REFERENCES endpoints (id),
  status                text NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending', 'delivered', 'failed', 'dead')),
  attempt_count         integer NOT NULL DEFAULT 0,
  next_attempt_at       timestamptz NOT NULL DEFAULT now(),
  lease_owner           text,
  lease_expires_at      timestamptz,
  last_error            text,
  ordering_key          text,
  -- retry budget restarts on manual replay
  attempts_before_replay integer NOT NULL DEFAULT 0,
  replayed_at           timestamptz,
  created_at            timestamptz NOT NULL DEFAULT now(),
  delivered_at          timestamptz,
  UNIQUE (event_id, endpoint_id)
);
CREATE INDEX deliveries_due_idx ON deliveries (endpoint_id, next_attempt_at)
  WHERE status IN ('pending', 'failed');
CREATE INDEX deliveries_ordering_idx ON deliveries (endpoint_id, ordering_key, outbox_id)
  WHERE status IN ('pending', 'failed') AND ordering_key IS NOT NULL;
CREATE INDEX deliveries_status_idx ON deliveries (status);

CREATE TABLE delivery_attempts (
  id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  delivery_id  bigint NOT NULL REFERENCES deliveries (id),
  attempt_no   integer NOT NULL,
  started_at   timestamptz NOT NULL DEFAULT now(),
  duration_ms  integer,
  http_status  integer,
  error        text,
  UNIQUE (delivery_id, attempt_no)
);

-- Consumer side -------------------------------------------------------------

-- Inserted in the same transaction as the consumer's effect.
CREATE TABLE processed_events (
  consumer     text NOT NULL,
  event_id     uuid NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);

-- Effects applied by the receiver simulator. Deliberately not unique on
-- event_id: a double effect shows up as two rows.
CREATE TABLE receiver_effects (
  id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  consumer   text NOT NULL,
  event_id   uuid NOT NULL,
  applied_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX receiver_effects_event_idx ON receiver_effects (consumer, event_id);
