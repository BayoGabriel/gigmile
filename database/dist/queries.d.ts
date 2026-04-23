import type { Pool, PoolClient } from "pg";
export type CustomerRow = {
    id: string;
    total_asset_value: string;
    repayment_term_weeks: number;
    amount_paid: string;
    outstanding_balance: string;
    created_at: string;
};
export declare function ensureCustomer(client: PoolClient, customerId: string): Promise<void>;
export declare function insertPaymentIfNew(client: PoolClient, args: {
    customerId: string;
    transactionReference: string;
    amount: string;
    status: string;
    transactionDate: string;
}): Promise<boolean>;
export declare function applyPaymentToCustomer(client: PoolClient, args: {
    customerId: string;
    amount: string;
}): Promise<void>;
export declare function ping(pool: Pool): Promise<void>;
