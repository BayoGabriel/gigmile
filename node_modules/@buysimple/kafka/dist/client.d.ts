import { Kafka } from "kafkajs";
import pino from "pino";
export declare function createKafka(brokers: string[], clientId: string, logger: pino.Logger): Kafka;
