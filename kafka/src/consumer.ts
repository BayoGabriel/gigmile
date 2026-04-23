import type { Consumer, Kafka } from "kafkajs";

export async function createConsumer(kafka: Kafka, groupId: string): Promise<Consumer> {
  const consumer = kafka.consumer({
    groupId,
    allowAutoTopicCreation: true,
    retry: { retries: 0 }
  });

  await consumer.connect();
  return consumer;
}
