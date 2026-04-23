import type { Kafka } from "kafkajs";

export type ProducerConfig = {
  maxRetries?: number;
  initialRetryTimeMs?: number;
  maxRetryTimeMs?: number;
};

export async function createProducer(kafka: Kafka, cfg: ProducerConfig = {}) {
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
