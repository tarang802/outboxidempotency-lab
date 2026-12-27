-- Providers choose their own event id format (evt_..., not always a uuid).
ALTER TABLE processed_events ALTER COLUMN event_id TYPE text;

-- Tables for the payment-webhook case study (examples/payment-webhooks).

CREATE TABLE payments (
  payment_id   text PRIMARY KEY,
  order_ref    text NOT NULL,
  amount_minor bigint NOT NULL CHECK (amount_minor > 0),
  status       text NOT NULL CHECK (status IN ('authorized', 'captured', 'refunded')),
  updated_at   timestamptz NOT NULL DEFAULT now()
);

-- Not unique on payment_id on purpose: a double credit shows up as two rows.
CREATE TABLE wallet_ledger (
  id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  customer_id  text NOT NULL,
  payment_id   text NOT NULL,
  amount_minor bigint NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX wallet_ledger_customer_idx ON wallet_ledger (customer_id);
