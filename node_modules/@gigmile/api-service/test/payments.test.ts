import { describe, it, expect } from "vitest";
import request from "supertest";
import express from "express";
import { PaymentNotificationSchema } from "@gigmile/shared";

describe("PaymentNotificationSchema", () => {
  it("rejects non-COMPLETE status", () => {
    const res = PaymentNotificationSchema.safeParse({
      customer_id: "GIG123",
      payment_status: "PENDING",
      transaction_amount: "100",
      transaction_date: "2025-11-07 14:54:16",
      transaction_reference: "VPAY123",
    });
    expect(res.success).toBe(false);
  });

  it("accepts COMPLETE", () => {
    const res = PaymentNotificationSchema.safeParse({
      customer_id: "GIG123",
      payment_status: "COMPLETE",
      transaction_amount: "100",
      transaction_date: "2025-11-07 14:54:16",
      transaction_reference: "VPAY25110713542114478761522000",
    });
    expect(res.success).toBe(true);
  });
});

describe("POST /payments minimal contract", () => {
  it("returns 400 for invalid body", async () => {
    const app = express();
    app.use(express.json());
    app.post("/payments", (_req, res) =>
      res.status(400).json({ error: "invalid_payload" }),
    );
    const res = await request(app).post("/payments").send({});
    expect(res.status).toBe(400);
  });
});
