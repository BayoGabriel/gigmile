"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.PaymentNotificationSchema = exports.PaymentStatus = void 0;
exports.toPaymentReceivedEvent = toPaymentReceivedEvent;
const zod_1 = require("zod");
exports.PaymentStatus = zod_1.z.literal("COMPLETE");
exports.PaymentNotificationSchema = zod_1.z.object({
    customer_id: zod_1.z.string().min(3).max(64),
    payment_status: exports.PaymentStatus,
    transaction_amount: zod_1.z
        .string()
        .regex(/^\d+$/)
        .transform((v) => BigInt(v)),
    transaction_date: zod_1.z
        .string()
        .min(1)
        .transform((v) => new Date(v.replace(" ", "T") + "Z"))
        .refine((d) => !Number.isNaN(d.getTime())),
    transaction_reference: zod_1.z.string().min(8).max(128)
});
function toPaymentReceivedEvent(input) {
    return {
        customerId: input.customer_id,
        transactionReference: input.transaction_reference,
        amount: input.transaction_amount.toString(),
        status: "COMPLETE",
        transactionDate: input.transaction_date.toISOString(),
        receivedAt: new Date().toISOString()
    };
}
