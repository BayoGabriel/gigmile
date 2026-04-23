"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.createConsumer = createConsumer;
async function createConsumer(kafka, groupId) {
    const consumer = kafka.consumer({
        groupId,
        allowAutoTopicCreation: true,
        retry: { retries: 0 }
    });
    await consumer.connect();
    return consumer;
}
