"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.EnvSchema = void 0;
exports.loadEnv = loadEnv;
const zod_1 = require("zod");
exports.EnvSchema = zod_1.z.object({
    POSTGRES_HOST: zod_1.z.string().min(1),
    POSTGRES_PORT: zod_1.z.coerce.number().int().positive(),
    POSTGRES_DB: zod_1.z.string().min(1),
    POSTGRES_USER: zod_1.z.string().min(1),
    POSTGRES_PASSWORD: zod_1.z.string().min(1),
    POSTGRES_POOL_MAX: zod_1.z.coerce.number().int().positive().default(20),
    KAFKA_BROKERS: zod_1.z.string().min(1),
    KAFKA_CLIENT_ID: zod_1.z.string().min(1),
    KAFKA_PAYMENTS_TOPIC: zod_1.z.string().min(1),
    KAFKA_PAYMENTS_DLQ_TOPIC: zod_1.z.string().min(1),
    KAFKA_PRODUCER_QUEUE_MAX: zod_1.z.coerce.number().int().positive().default(50000),
    KAFKA_PRODUCER_MAX_RETRIES: zod_1.z.coerce.number().int().nonnegative().default(6),
    KAFKA_PRODUCER_BASE_BACKOFF_MS: zod_1.z.coerce
        .number()
        .int()
        .positive()
        .default(50),
    REDIS_URL: zod_1.z.string().min(1).optional(),
    API_PORT: zod_1.z.coerce.number().int().positive().default(3000),
    WORKER_CONCURRENCY: zod_1.z.coerce.number().int().positive().default(1),
    WORKER_MAX_RETRIES: zod_1.z.coerce.number().int().positive().default(8),
    INGEST_DEDUP_TTL_SECONDS: zod_1.z.coerce.number().int().positive().default(86400),
    LOG_LEVEL: zod_1.z.string().min(1).default("info"),
});
function loadEnv(raw) {
    return exports.EnvSchema.parse(raw);
}
