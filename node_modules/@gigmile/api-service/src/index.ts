import "dotenv/config";
import express from "express";
import helmet from "helmet";
import pino from "pino";
import pinoHttp from "pino-http";
import {
  Registry,
  collectDefaultMetrics,
  Counter,
  Histogram,
} from "prom-client";
import { createClient } from "redis";
import {
  loadEnv,
  PaymentNotificationSchema,
  toPaymentReceivedEvent,
} from "@gigmile/shared";
import { createKafka, createProducer } from "@gigmile/kafka";

const env = loadEnv(process.env);
const logger = pino({ level: env.LOG_LEVEL });

const register = new Registry();
collectDefaultMetrics({ register });

const httpRequests = new Counter({
  name: "http_requests_total",
  help: "Total HTTP requests",
  labelNames: ["method", "route", "status"] as const,
  registers: [register],
});

const httpLatency = new Histogram({
  name: "http_request_duration_seconds",
  help: "HTTP request latency in seconds",
  labelNames: ["method", "route", "status"] as const,
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5],
  registers: [register],
});

const app = express();
app.use(helmet());
app.use(express.json({ limit: "64kb" }));
app.use(
  pinoHttp({
    logger,
    customSuccessMessage: function () {
      return "request_completed";
    },
  }),
);

app.use((req, res, next) => {
  const start = process.hrtime.bigint();
  res.on("finish", () => {
    const route = (req.route && req.route.path) || req.path || "unknown";
    const status = String(res.statusCode);
    httpRequests.inc({ method: req.method, route, status });
    const end = process.hrtime.bigint();
    const seconds = Number(end - start) / 1e9;
    httpLatency.observe({ method: req.method, route, status }, seconds);
  });
  next();
});

let redisClient: ReturnType<typeof createClient> | null = null;

let producerInflight = 0;
let producerQueueDepth = 0;

async function sleep(ms: number) {
  await new Promise((r) => setTimeout(r, ms));
}

async function sendWithRetry(
  producer: Awaited<ReturnType<typeof createProducer>>,
  args: Parameters<typeof producer.send>[0],
) {
  let attempt = 0;
  while (true) {
    try {
      producerInflight += 1;
      await producer.send(args);
      return;
    } catch (err) {
      attempt += 1;
      if (attempt > env.KAFKA_PRODUCER_MAX_RETRIES) throw err;
      const backoff = Math.min(
        2000,
        env.KAFKA_PRODUCER_BASE_BACKOFF_MS * 2 ** attempt,
      );
      logger.warn({ attempt, backoff, err }, "kafka_produce_retry");
      await sleep(backoff);
    } finally {
      producerInflight -= 1;
    }
  }
}

async function initRedis() {
  if (!env.REDIS_URL) return;
  const client = createClient({ url: env.REDIS_URL });
  client.on("error", (err) => logger.error({ err }, "redis_error"));
  await client.connect();
  redisClient = client;
}

const kafka = createKafka(
  env.KAFKA_BROKERS.split(","),
  env.KAFKA_CLIENT_ID,
  logger,
);

async function main() {
  await initRedis();
  const producer = await createProducer(kafka, {
    maxRetries: env.KAFKA_PRODUCER_MAX_RETRIES,
    initialRetryTimeMs: env.KAFKA_PRODUCER_BASE_BACKOFF_MS,
    maxRetryTimeMs: 2000,
  });

  app.get("/healthz", (_req, res) => res.status(200).json({ ok: true }));

  app.get("/readyz", async (_req, res) => {
    try {
      if (redisClient) await redisClient.ping();
      res.status(200).json({ ok: true });
    } catch (e) {
      res.status(503).json({ ok: false });
    }
  });

  app.get("/metrics", async (_req, res) => {
    res.setHeader("Content-Type", register.contentType);
    res.status(200).send(await register.metrics());
  });

  app.post("/payments", async (req, res) => {
    if (producerQueueDepth >= env.KAFKA_PRODUCER_QUEUE_MAX) {
      return res.status(503).json({ error: "kafka_backpressure" });
    }

    const parsed = PaymentNotificationSchema.safeParse(req.body);
    if (!parsed.success) {
      return res
        .status(400)
        .json({ error: "invalid_payload", details: parsed.error.flatten() });
    }

    const event = toPaymentReceivedEvent(parsed.data);

    if (redisClient) {
      const key = `ingest:${event.transactionReference}`;
      const ok = await redisClient.set(key, "1", {
        NX: true,
        EX: env.INGEST_DEDUP_TTL_SECONDS,
      });
      if (ok !== "OK") {
        return res.status(202).json({ accepted: true });
      }
    }

    producerQueueDepth += 1;
    try {
      await sendWithRetry(producer, {
        topic: env.KAFKA_PAYMENTS_TOPIC,
        messages: [
          {
            key: event.customerId,
            value: JSON.stringify(event),
            headers: { schema: Buffer.from("payment_received_v1") },
          },
        ],
        acks: -1,
        timeout: 10_000,
      });
    } catch (err) {
      logger.error({ err }, "kafka_produce_failed");
      return res.status(503).json({ error: "kafka_unavailable" });
    } finally {
      producerQueueDepth -= 1;
    }

    return res.status(202).json({ accepted: true });
  });

  const server = app.listen(env.API_PORT, () => {
    logger.info({ port: env.API_PORT }, "api_listening");
  });

  const shutdown = async () => {
    logger.info("shutdown_start");
    server.close();
    try {
      await producer.disconnect();
    } catch (e) {
      logger.error({ e }, "producer_disconnect_error");
    }
    try {
      if (redisClient) await redisClient.quit();
    } catch (e) {
      logger.error({ e }, "redis_quit_error");
    }
    process.exit(0);
  };

  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
}

main().catch((err) => {
  logger.error({ err }, "fatal");
  process.exit(1);
});
