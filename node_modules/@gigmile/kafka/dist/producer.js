"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.createProducer = createProducer;
async function createProducer(kafka, cfg = {}) {
    const producer = kafka.producer({
        allowAutoTopicCreation: true,
        idempotent: true,
        maxInFlightRequests: 5,
        retry: {
            retries: cfg.maxRetries ?? 6,
            initialRetryTime: cfg.initialRetryTimeMs ?? 50,
            maxRetryTime: cfg.maxRetryTimeMs ?? 2000,
        },
    });
    await producer.connect();
    return producer;
}
