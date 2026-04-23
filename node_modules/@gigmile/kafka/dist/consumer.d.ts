import type { Consumer, Kafka } from "kafkajs";
export declare function createConsumer(kafka: Kafka, groupId: string): Promise<Consumer>;
