import type { Pool, PoolClient } from "pg";

export type CustomerRow = {
  id: string;
  total_asset_value: string;
  repayment_term_weeks: number;
  amount_paid: string;
  outstanding_balance: string;
  created_at: string;
};

export async function ensureCustomer(client: PoolClient, customerId: string) {
  await client.query(
    "INSERT INTO customers(id) VALUES ($1) ON CONFLICT (id) DO NOTHING",
    [customerId]
  );
}

export async function insertPaymentIfNew(
  client: PoolClient,
  args: {
    customerId: string;
    transactionReference: string;
    amount: string;
    status: string;
    transactionDate: string;
  }
): Promise<boolean> {
  const res = await client.query(
    "INSERT INTO payments(customer_id, transaction_reference, amount, status, transaction_date) VALUES ($1,$2,$3,$4,$5) ON CONFLICT (transaction_reference) DO NOTHING RETURNING id",
    [args.customerId, args.transactionReference, args.amount, args.status, args.transactionDate]
  );
  return res.rowCount === 1;
}

export async function applyPaymentToCustomer(
  client: PoolClient,
  args: { customerId: string; amount: string }
) {
  await client.query(
    "UPDATE customers SET amount_paid = amount_paid + $2::numeric, outstanding_balance = GREATEST(outstanding_balance - $2::numeric, 0) WHERE id = $1",
    [args.customerId, args.amount]
  );
}

export async function ping(pool: Pool) {
  await pool.query("SELECT 1");
}
