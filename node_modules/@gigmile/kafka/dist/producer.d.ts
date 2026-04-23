import type { Kafka } from "kafkajs";
export type ProducerConfig = {
    maxRetries?: number;
    initialRetryTimeMs?: number;
    maxRetryTimeMs?: number;
};
export declare function createProducer(kafka: Kafka, cfg?: ProducerConfig): Promise<import("kafkajs").Producer>;
