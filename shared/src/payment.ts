import { z } from "zod";

export const PaymentStatus = z.literal("COMPLETE");

const DateTimeInput = z
  .string()
  .min(1)
  .refine(
    (v) =>
      /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(v) ||
      /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,3})?Z$/.test(v),
  )
  .transform((v) => {
    const normalized = v.includes("T") ? v : v.replace(" ", "T") + "Z";
    return new Date(normalized);
  })
  .refine((d) => !Number.isNaN(d.getTime()));

export const PaymentNotificationSchema = z.object({
  customer_id: z.string().min(3).max(64),
  payment_status: PaymentStatus,
  transaction_amount: z
    .string()
    .regex(/^\d+$/)
    .transform((v) => BigInt(v))
    .refine((v) => v > 0n),
  transaction_date: DateTimeInput,
  transaction_reference: z.string().min(8).max(128),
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

export function toPaymentReceivedEvent(
  input: PaymentNotification,
): PaymentReceivedEvent {
  return {
    customerId: input.customer_id,
    transactionReference: input.transaction_reference,
    amount: input.transaction_amount.toString(),
    status: "COMPLETE",
    transactionDate: input.transaction_date.toISOString(),
    receivedAt: new Date().toISOString(),
  };
}
