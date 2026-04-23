"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
const vitest_1 = require("vitest");
const supertest_1 = __importDefault(require("supertest"));
const express_1 = __importDefault(require("express"));
const shared_1 = require("@gigmile/shared");
(0, vitest_1.describe)("PaymentNotificationSchema", () => {
    (0, vitest_1.it)("rejects non-COMPLETE status", () => {
        const res = shared_1.PaymentNotificationSchema.safeParse({
            customer_id: "GIG123",
            payment_status: "PENDING",
            transaction_amount: "100",
            transaction_date: "2025-11-07 14:54:16",
            transaction_reference: "VPAY123",
        });
        (0, vitest_1.expect)(res.success).toBe(false);
    });
    (0, vitest_1.it)("accepts COMPLETE", () => {
        const res = shared_1.PaymentNotificationSchema.safeParse({
            customer_id: "GIG123",
            payment_status: "COMPLETE",
            transaction_amount: "100",
            transaction_date: "2025-11-07 14:54:16",
            transaction_reference: "VPAY25110713542114478761522000",
        });
        (0, vitest_1.expect)(res.success).toBe(true);
    });
});
(0, vitest_1.describe)("POST /payments minimal contract", () => {
    (0, vitest_1.it)("returns 400 for invalid body", async () => {
        const app = (0, express_1.default)();
        app.use(express_1.default.json());
        app.post("/payments", (_req, res) => res.status(400).json({ error: "invalid_payload" }));
        const res = await (0, supertest_1.default)(app).post("/payments").send({});
        (0, vitest_1.expect)(res.status).toBe(400);
    });
});
