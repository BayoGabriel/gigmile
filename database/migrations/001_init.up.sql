CREATE TABLE IF NOT EXISTS customers (
  id text PRIMARY KEY,
  total_asset_value numeric NOT NULL DEFAULT 1000000,
  repayment_term_weeks integer NOT NULL DEFAULT 50,
  amount_paid numeric NOT NULL DEFAULT 0,
  outstanding_balance numeric NOT NULL DEFAULT 1000000,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS payments (
  id bigserial PRIMARY KEY,
  customer_id text NOT NULL REFERENCES customers(id) ON DELETE RESTRICT,
  transaction_reference text NOT NULL UNIQUE,
  amount numeric NOT NULL,
  status text NOT NULL,
  transaction_date timestamptz NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS payments_customer_date_idx ON payments(customer_id, transaction_date DESC);
CREATE INDEX IF NOT EXISTS payments_created_at_idx ON payments(created_at DESC);
