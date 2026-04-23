import { z } from "zod";

export const EnvSchema = z.object({
  POSTGRES_HOST: z.string().min(1),
  POSTGRES_PORT: z.coerce.number().int().positive(),
  POSTGRES_DB: z.string().min(1),
  POSTGRES_USER: z.string().min(1),
  POSTGRES_PASSWORD: z.string().min(1),
  POSTGRES_POOL_MAX: z.coerce.number().int().positive().default(20),
  KAFKA_BROKERS: z.string().min(1),
  KAFKA_CLIENT_ID: z.string().min(1),
  KAFKA_PAYMENTS_TOPIC: z.string().min(1),
  KAFKA_PAYMENTS_DLQ_TOPIC: z.string().min(1),
  REDIS_URL: z.string().min(1).optional(),
  API_PORT: z.coerce.number().int().positive().default(3000),
  WORKER_CONCURRENCY: z.coerce.number().int().positive().default(1),
  WORKER_MAX_RETRIES: z.coerce.number().int().positive().default(8),
  INGEST_DEDUP_TTL_SECONDS: z.coerce.number().int().positive().default(86400),
  LOG_LEVEL: z.string().min(1).default("info")
});

export type Env = z.infer<typeof EnvSchema>;

export function loadEnv(raw: NodeJS.ProcessEnv): Env {
  return EnvSchema.parse(raw);
}
