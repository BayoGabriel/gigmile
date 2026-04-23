"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.PaymentNotificationSchema = exports.PaymentStatus = void 0;
exports.toPaymentReceivedEvent = toPaymentReceivedEvent;
const zod_1 = require("zod");
exports.PaymentStatus = zod_1.z.literal("COMPLETE");
const DateTimeInput = zod_1.z
    .string()
    .min(1)
    .refine((v) => /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(v) ||
    /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,3})?Z$/.test(v))
    .transform((v) => {
    const normalized = v.includes("T") ? v : v.replace(" ", "T") + "Z";
    return new Date(normalized);
})
    .refine((d) => !Number.isNaN(d.getTime()));
exports.PaymentNotificationSchema = zod_1.z.object({
    customer_id: zod_1.z.string().min(3).max(64),
    payment_status: exports.PaymentStatus,
    transaction_amount: zod_1.z
        .string()
        .regex(/^\d+$/)
        .transform((v) => BigInt(v))
        .refine((v) => v > 0n),
    transaction_date: DateTimeInput,
    transaction_reference: zod_1.z.string().min(8).max(128),
});
function toPaymentReceivedEvent(input) {
    return {
        customerId: input.customer_id,
        transactionReference: input.transaction_reference,
        amount: input.transaction_amount.toString(),
        status: "COMPLETE",
        transactionDate: input.transaction_date.toISOString(),
        receivedAt: new Date().toISOString(),
    };
}
