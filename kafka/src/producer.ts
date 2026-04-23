import type { Kafka } from "kafkajs";

export type ProducerConfig = {
  topic: string;
};

export async function createProducer(kafka: Kafka) {
  const producer = kafka.producer({
    allowAutoTopicCreation: true,
    idempotent: true,
    maxInFlightRequests: 5
  });

  await producer.connect();

  return producer;
}
