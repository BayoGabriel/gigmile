"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.createKafka = createKafka;
const kafkajs_1 = require("kafkajs");
function createKafka(brokers, clientId, logger) {
    return new kafkajs_1.Kafka({
        clientId,
        brokers,
        logLevel: kafkajs_1.logLevel.NOTHING,
        logCreator: () => {
            return ({ level, log, }) => {
                const msg = { ...log, level };
                logger.debug(msg);
            };
        },
    });
}
