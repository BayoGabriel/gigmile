"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.ensureCustomer = ensureCustomer;
exports.insertPaymentIfNew = insertPaymentIfNew;
exports.applyPaymentToCustomer = applyPaymentToCustomer;
exports.ping = ping;
async function ensureCustomer(client, customerId) {
    await client.query("INSERT INTO customers(id) VALUES ($1) ON CONFLICT (id) DO NOTHING", [customerId]);
}
async function insertPaymentIfNew(client, args) {
    const res = await client.query("INSERT INTO payments(customer_id, transaction_reference, amount, status, transaction_date) VALUES ($1,$2,$3,$4,$5) ON CONFLICT (transaction_reference) DO NOTHING RETURNING id", [args.customerId, args.transactionReference, args.amount, args.status, args.transactionDate]);
    return res.rowCount === 1;
}
async function applyPaymentToCustomer(client, args) {
    await client.query("UPDATE customers SET amount_paid = amount_paid + $2::numeric, outstanding_balance = GREATEST(outstanding_balance - $2::numeric, 0) WHERE id = $1", [args.customerId, args.amount]);
}
async function ping(pool) {
    await pool.query("SELECT 1");
}
