"use strict";
var __createBinding = (this && this.__createBinding) || (Object.create ? (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    var desc = Object.getOwnPropertyDescriptor(m, k);
    if (!desc || ("get" in desc ? !m.__esModule : desc.writable || desc.configurable)) {
      desc = { enumerable: true, get: function() { return m[k]; } };
    }
    Object.defineProperty(o, k2, desc);
}) : (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    o[k2] = m[k];
}));
var __setModuleDefault = (this && this.__setModuleDefault) || (Object.create ? (function(o, v) {
    Object.defineProperty(o, "default", { enumerable: true, value: v });
}) : function(o, v) {
    o["default"] = v;
});
var __importStar = (this && this.__importStar) || (function () {
    var ownKeys = function(o) {
        ownKeys = Object.getOwnPropertyNames || function (o) {
            var ar = [];
            for (var k in o) if (Object.prototype.hasOwnProperty.call(o, k)) ar[ar.length] = k;
            return ar;
        };
        return ownKeys(o);
    };
    return function (mod) {
        if (mod && mod.__esModule) return mod;
        var result = {};
        if (mod != null) for (var k = ownKeys(mod), i = 0; i < k.length; i++) if (k[i] !== "default") __createBinding(result, mod, k[i]);
        __setModuleDefault(result, mod);
        return result;
    };
})();
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
require("dotenv/config");
const pino_1 = __importDefault(require("pino"));
const prom_client_1 = require("prom-client");
const redis_1 = require("redis");
const zod_1 = require("zod");
const shared_1 = require("@gigmile/shared");
const kafka_1 = require("@gigmile/kafka");
const database_1 = require("@gigmile/database");
const env = (0, shared_1.loadEnv)(process.env);
const logger = (0, pino_1.default)({ level: env.LOG_LEVEL });
const register = new prom_client_1.Registry();
(0, prom_client_1.collectDefaultMetrics)({ register });
const consumed = new prom_client_1.Counter({
    name: "payments_consumed_total",
    help: "Total payments consumed",
    registers: [register],
});
const processed = new prom_client_1.Counter({
    name: "payments_processed_total",
    help: "Total payments processed",
    labelNames: ["result"],
    registers: [register],
});
const processingLatency = new prom_client_1.Histogram({
    name: "payment_processing_duration_seconds",
    help: "Payment processing latency in seconds",
    buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5],
    registers: [register],
});
const PaymentReceivedEventSchema = zod_1.z.object({
    customerId: zod_1.z.string().min(3).max(64),
    transactionReference: zod_1.z.string().min(8).max(128),
    amount: zod_1.z.string().regex(/^\d+$/),
    status: zod_1.z.literal("COMPLETE"),
    transactionDate: zod_1.z.string().datetime(),
    receivedAt: zod_1.z.string().datetime(),
});
let redisClient = null;
async function initRedis() {
    if (!env.REDIS_URL)
        return;
    const client = (0, redis_1.createClient)({ url: env.REDIS_URL });
    client.on("error", (err) => logger.error({ err }, "redis_error"));
    await client.connect();
    redisClient = client;
}
const pool = (0, database_1.createPool)({
    host: env.POSTGRES_HOST,
    port: env.POSTGRES_PORT,
    database: env.POSTGRES_DB,
    user: env.POSTGRES_USER,
    password: env.POSTGRES_PASSWORD,
    poolMax: env.POSTGRES_POOL_MAX,
}, logger);
const kafka = (0, kafka_1.createKafka)(env.KAFKA_BROKERS.split(","), env.KAFKA_CLIENT_ID, logger);
async function sleep(ms) {
    await new Promise((r) => setTimeout(r, ms));
}
async function withRetry(fn, maxRetries) {
    let attempt = 0;
    while (true) {
        try {
            return await fn();
        }
        catch (err) {
            attempt += 1;
            if (attempt > maxRetries)
                throw err;
            const backoff = Math.min(5000, 50 * 2 ** attempt);
            logger.warn({ attempt, backoff, err }, "processing_retry");
            await sleep(backoff);
        }
    }
}
async function processEvent(event) {
    const end = processingLatency.startTimer();
    const client = await pool.connect();
    try {
        await client.query("BEGIN");
        await (0, database_1.ensureCustomer)(client, event.customerId);
        const inserted = await (0, database_1.insertPaymentIfNew)(client, {
            customerId: event.customerId,
            transactionReference: event.transactionReference,
            amount: event.amount,
            status: event.status,
            transactionDate: event.transactionDate,
        });
        if (!inserted) {
            await client.query("COMMIT");
            processed.inc({ result: "duplicate" });
            end();
            return;
        }
        await (0, database_1.applyPaymentToCustomer)(client, {
            customerId: event.customerId,
            amount: event.amount,
        });
        await client.query("COMMIT");
        processed.inc({ result: "applied" });
        end();
    }
    catch (err) {
        await client.query("ROLLBACK");
        processed.inc({ result: "failed" });
        end();
        throw err;
    }
    finally {
        client.release();
    }
}
async function main() {
    await initRedis();
    const consumer = await (0, kafka_1.createConsumer)(kafka, "payments-worker");
    const dlqProducer = await (0, kafka_1.createProducer)(kafka, {
        maxRetries: env.KAFKA_PRODUCER_MAX_RETRIES,
        initialRetryTimeMs: env.KAFKA_PRODUCER_BASE_BACKOFF_MS,
        maxRetryTimeMs: 2000,
    });
    await consumer.subscribe({
        topic: env.KAFKA_PAYMENTS_TOPIC,
        fromBeginning: false,
    });
    await consumer.run({
        partitionsConsumedConcurrently: env.WORKER_CONCURRENCY,
        eachMessage: async ({ message, partition, topic }) => {
            consumed.inc();
            const value = message.value?.toString("utf8");
            if (!value) {
                logger.warn({ topic, partition }, "empty_message");
                return;
            }
            const parsedJson = (() => {
                try {
                    return JSON.parse(value);
                }
                catch (e) {
                    return null;
                }
            })();
            const parsed = PaymentReceivedEventSchema.safeParse(parsedJson);
            if (!parsed.success) {
                await dlqProducer.send({
                    topic: env.KAFKA_PAYMENTS_DLQ_TOPIC,
                    messages: [
                        {
                            key: message.key?.toString() || "unknown",
                            value,
                            headers: {
                                reason: Buffer.from("schema_validation_failed"),
                                sourceTopic: Buffer.from(topic),
                                partition: Buffer.from(String(partition)),
                            },
                        },
                    ],
                });
                logger.warn({ topic, partition }, "sent_to_dlq_schema_validation");
                return;
            }
            const event = parsed.data;
            if (redisClient) {
                const key = `processed:${event.transactionReference}`;
                const already = await redisClient.get(key);
                if (already) {
                    processed.inc({ result: "duplicate" });
                    return;
                }
            }
            try {
                await withRetry(() => processEvent(event), env.WORKER_MAX_RETRIES);
                if (redisClient) {
                    const key = `processed:${event.transactionReference}`;
                    await redisClient.set(key, "1", { EX: 7 * 86400 });
                }
            }
            catch (err) {
                await dlqProducer.send({
                    topic: env.KAFKA_PAYMENTS_DLQ_TOPIC,
                    messages: [
                        {
                            key: event.customerId,
                            value,
                            headers: {
                                reason: Buffer.from("processing_failed"),
                                error: Buffer.from(String(err?.message || err)),
                            },
                        },
                    ],
                });
                logger.error({ err, event }, "processing_failed_sent_to_dlq");
                throw err;
            }
        },
    });
    const shutdown = async () => {
        logger.info("shutdown_start");
        try {
            await consumer.disconnect();
        }
        catch (e) {
            logger.error({ e }, "consumer_disconnect_error");
        }
        try {
            await dlqProducer.disconnect();
        }
        catch (e) {
            logger.error({ e }, "producer_disconnect_error");
        }
        try {
            await pool.end();
        }
        catch (e) {
            logger.error({ e }, "pool_end_error");
        }
        try {
            if (redisClient)
                await redisClient.quit();
        }
        catch (e) {
            logger.error({ e }, "redis_quit_error");
        }
        process.exit(0);
    };
    process.on("SIGINT", shutdown);
    process.on("SIGTERM", shutdown);
    const http = await Promise.resolve().then(() => __importStar(require("node:http")));
    const server = http.createServer(async (req, res) => {
        if (req.url === "/healthz") {
            res.writeHead(200, { "Content-Type": "application/json" });
            res.end(JSON.stringify({ ok: true }));
            return;
        }
        if (req.url === "/metrics") {
            res.writeHead(200, { "Content-Type": register.contentType });
            res.end(await register.metrics());
            return;
        }
        if (req.url === "/readyz") {
            try {
                await pool.query("SELECT 1");
                if (redisClient)
                    await redisClient.ping();
                res.writeHead(200, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ ok: true }));
            }
            catch (e) {
                res.writeHead(503, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ ok: false }));
            }
            return;
        }
        res.writeHead(404);
        res.end();
    });
    server.listen(3100, () => logger.info({ port: 3100 }, "worker_http_listening"));
}
main().catch((err) => {
    logger.error({ err }, "fatal");
    process.exit(1);
});
