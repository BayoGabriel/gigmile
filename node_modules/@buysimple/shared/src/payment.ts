import { z } from "zod";

export const PaymentStatus = z.literal("COMPLETE");

export const PaymentNotificationSchema = z.object({
  customer_id: z.string().min(3).max(64),
  payment_status: PaymentStatus,
  transaction_amount: z
    .string()
    .regex(/^\d+$/)
    .transform((v) => BigInt(v)),
  transaction_date: z
    .string()
    .min(1)
    .transform((v) => new Date(v.replace(" ", "T") + "Z"))
    .refine((d) => !Number.isNaN(d.getTime())),
  transaction_reference: z.string().min(8).max(128)
});

export type PaymentNotification = z.infer<typeof PaymentNotificationSchema>;

export type PaymentReceivedEvent = {
  customerId: string;
  transactionReference: string;
  amount: string;
  status: "COMPLETE";
  transactionDate: string;
  receivedAt: string;
};

export function toPaymentReceivedEvent(input: PaymentNotification): PaymentReceivedEvent {
  return {
    customerId: input.customer_id,
    transactionReference: input.transaction_reference,
    amount: input.transaction_amount.toString(),
    status: "COMPLETE",
    transactionDate: input.transaction_date.toISOString(),
    receivedAt: new Date().toISOString()
  };
}
