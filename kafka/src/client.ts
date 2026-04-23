import { Kafka, logLevel } from "kafkajs";
import pino from "pino";

export function createKafka(
  brokers: string[],
  clientId: string,
  logger: pino.Logger,
) {
  return new Kafka({
    clientId,
    brokers,
    logLevel: logLevel.NOTHING,
    logCreator: () => {
      return ({
        level,
        log,
      }: {
        level: number;
        log: Record<string, unknown>;
      }) => {
        const msg = { ...log, level };
        logger.debug(msg);
      };
    },
  });
}
