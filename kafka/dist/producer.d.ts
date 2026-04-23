import type { Kafka } from "kafkajs";
export type ProducerConfig = {
    topic: string;
};
export declare function createProducer(kafka: Kafka): Promise<import("kafkajs").Producer>;
