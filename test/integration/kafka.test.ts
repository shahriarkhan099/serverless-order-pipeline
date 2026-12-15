import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, before, describe, test } from "node:test";
import type { KafkaJS } from "@confluentinc/kafka-javascript";
import {
  createKafka,
  createProducer,
  KafkaEventPublisher,
  kafkaTopics,
  type Consumer,
} from "../../src/infrastructure/kafka/kafka.js";
import { requireEnv } from "../support/database.js";
import { recordingLogger } from "../support/logger.js";

const { logger, lines } = recordingLogger();
const kafka = createKafka(
  { brokers: requireEnv("KAFKA_BROKERS").split(","), clientId: "integration-test", credentials: undefined },
  logger,
);
const producer = createProducer(kafka, 15_000);
const publisher = new KafkaEventPublisher(producer, { topic: kafkaTopics.orders, source: "/order-pipeline" });
let consumer: Consumer | undefined;

before(() => producer.connect());
after(async () => {
  await consumer?.disconnect();
  await producer.disconnect();
});

describe("Kafka", () => {
  test("a published event reaches a plain consumer with its key, CloudEvent value and content type", async () => {
    const event = {
      id: randomUUID(),
      type: "order.placed",
      aggregateId: randomUUID(),
      payload: { sku: "mug" },
      occurredAt: new Date(),
      traceparent: null,
      tracestate: null,
    };
    // A new group that reads from the start, so a message published while it joins is never missed.
    consumer = kafka.consumer({ kafkaJS: { groupId: `integration-${randomUUID()}`, fromBeginning: true } });
    await consumer.connect();
    await consumer.subscribe({ topics: [kafkaTopics.orders] });
    const received = new Promise<KafkaJS.KafkaMessage>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("nothing arrived within 20s")), 20_000);
      void consumer?.run({
        eachMessage: ({ message }) => {
          if (message.key?.toString() === event.aggregateId) {
            clearTimeout(timer);
            resolve(message);
          }
          return Promise.resolve();
        },
      });
    });

    await publisher.publish([event]);

    const message = await received;
    const value = JSON.parse(message.value?.toString() ?? "") as Record<string, unknown>;
    assert.deepEqual(
      [value.id, value.type, value.subject, value.data],
      [event.id, event.type, event.aggregateId, event.payload],
    );
    assert.equal(message.headers?.["content-type"]?.toString(), "application/cloudevents+json");
  });

  test("client logs go through the service logger", () => {
    assert.ok(lines.some((line) => line.component === "kafka" && line.msg === "Producer connected"));
  });
});
