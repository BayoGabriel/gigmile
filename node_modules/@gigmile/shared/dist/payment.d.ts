import { z } from "zod";
export declare const PaymentStatus: z.ZodLiteral<"COMPLETE">;
export declare const PaymentNotificationSchema: z.ZodObject<{
    customer_id: z.ZodString;
    payment_status: z.ZodLiteral<"COMPLETE">;
    transaction_amount: z.ZodEffects<z.ZodEffects<z.ZodString, bigint, string>, bigint, string>;
    transaction_date: z.ZodEffects<z.ZodEffects<z.ZodEffects<z.ZodString, string, string>, Date, string>, Date, string>;
    transaction_reference: z.ZodString;
}, "strip", z.ZodTypeAny, {
    customer_id: string;
    payment_status: "COMPLETE";
    transaction_amount: bigint;
    transaction_date: Date;
    transaction_reference: string;
}, {
    customer_id: string;
    payment_status: "COMPLETE";
    transaction_amount: string;
    transaction_date: string;
    transaction_reference: string;
}>;
export type PaymentNotification = z.infer<typeof PaymentNotificationSchema>;
export type PaymentReceivedEvent = {
    customerId: string;
    transactionReference: string;
    amount: string;
    status: "COMPLETE";
    transactionDate: string;
    receivedAt: string;
};
export declare function toPaymentReceivedEvent(input: PaymentNotification): PaymentReceivedEvent;
