import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import { UnpublishableEventError, type OutboxEvent } from "../../../src/application/ports.js";
import type { KafkaConfig } from "../../../src/infrastructure/config.js";
import {
  clientConfig,
  createProducer,
  kafkaLogger,
  KafkaEventPublisher,
  type Kafka,
  type Producer,
} from "../../../src/infrastructure/kafka/kafka.js";
import { recordingLogger, silentLogger } from "../../support/logger.js";
import { finishedSpans, upstream } from "../../support/tracing.js";

const destination = { topic: "orders.events", source: "/order-pipeline" };

function anEvent(overrides: Partial<OutboxEvent> = {}): OutboxEvent {
  return {
    id: "0193c6a2-9b44-7d08-b1e3-2a6c4f8d0e57",
    type: "order.confirmed",
    aggregateId: "0193c6a2-8e1f-7c4e-9a52-3c1d7f0b5e21",
    payload: { qty: 2 },
    occurredAt: new Date("2026-12-15T09:30:01.250Z"),
    traceparent: null,
    tracestate: null,
    ...overrides,
  };
}

function producerSending(send: Producer["send"]): Pick<Producer, "send"> {
  return { send };
}

function kafkaError(code: number): Error {
  return Object.assign(new Error(`Broker: code ${code}`), { code });
}

describe("KafkaEventPublisher", () => {
  test("sends each event as a structured CloudEvent keyed by its aggregate", async () => {
    const records: unknown[] = [];
    const publisher = new KafkaEventPublisher(
      producerSending((record) => {
        records.push(record);
        return Promise.resolve([]);
      }),
      destination,
    );

    await publisher.publish([
      anEvent(),
      anEvent({ traceparent: upstream.traceparent, tracestate: upstream.tracestate }),
    ]);

    const envelope = {
      specversion: "1.0",
      id: "0193c6a2-9b44-7d08-b1e3-2a6c4f8d0e57",
      source: "/order-pipeline",
      type: "order.confirmed",
      subject: "0193c6a2-8e1f-7c4e-9a52-3c1d7f0b5e21",
      time: "2026-12-15T09:30:01.250Z",
      datacontenttype: "application/json",
      data: { qty: 2 },
    };
    const message = (event: object) => ({
      key: "0193c6a2-8e1f-7c4e-9a52-3c1d7f0b5e21",
      value: JSON.stringify(event),
      headers: { "content-type": "application/cloudevents+json" },
    });
    assert.deepEqual(records, [
      {
        topic: "orders.events",
        messages: [
          message(envelope),
          message({ ...envelope, traceparent: upstream.traceparent, tracestate: upstream.tracestate }),
        ],
      },
    ]);
  });

  test("sends a batch in one producer span linked to the trace of every event", async () => {
    finishedSpans.reset();
    const publisher = new KafkaEventPublisher(
      producerSending(() => Promise.resolve([])),
      destination,
    );

    await publisher.publish([anEvent({ traceparent: upstream.traceparent }), anEvent()]);

    const [span = assert.fail("no span")] = finishedSpans.getFinishedSpans();
    assert.deepEqual(
      [span.name, span.attributes["messaging.batch.message_count"], span.links.map((link) => link.context.spanId)],
      ["send orders.events", 2, [upstream.spanId]],
    );
  });

  test("reports a record the broker can never accept as unpublishable, and anything else as it is", async () => {
    const failingWith = (error: Error) =>
      new KafkaEventPublisher(
        producerSending(() => Promise.reject(error)),
        destination,
      ).publish([anEvent()]);

    for (const code of [KafkaJS.ErrorCodes.ERR_MSG_SIZE_TOO_LARGE, KafkaJS.ErrorCodes.ERR_INVALID_RECORD]) {
      const fault = kafkaError(code);
      await assert.rejects(failingWith(fault), (error: unknown) => {
        assert.ok(error instanceof UnpublishableEventError);
        assert.equal(error.cause, fault);
        return true;
      });
    }
    const notRecordFaults = [
      kafkaError(KafkaJS.ErrorCodes.ERR__ALL_BROKERS_DOWN),
      Object.assign(new Error("socket hang up"), { code: "ECONNRESET" }),
      new Error("no code"),
      Object.assign(
        { name: "Error", message: "not an Error instance" },
        { code: KafkaJS.ErrorCodes.ERR_MSG_SIZE_TOO_LARGE },
      ),
    ];
    for (const other of notRecordFaults) {
      await assert.rejects(failingWith(other), (error: unknown) => error === other);
    }
  });
});

describe("Kafka configuration", () => {
  test("uses SASL/SCRAM over TLS only when credentials are configured", () => {
    const settings = (credentials: KafkaConfig["credentials"]) => {
      const { kafkaJS } = clientConfig({ brokers: ["b1:9096"], clientId: "test", credentials }, silentLogger);
      assert.ok(kafkaJS);
      const { logger, ...rest } = kafkaJS;
      assert.equal(typeof logger?.info, "function");
      return rest;
    };
    const common = { brokers: ["b1:9096"], clientId: "test", logLevel: KafkaJS.logLevel.WARN };

    assert.deepEqual(settings(undefined), common);
    assert.deepEqual(settings({ username: "relay", password: "secret" }), {
      ...common,
      ssl: true,
      sasl: { mechanism: "scram-sha-512", username: "relay", password: "secret" },
    });
  });

  test("makes the producer idempotent and bounds how long a send may take", () => {
    const configs: unknown[] = [];
    const kafka = {
      producer: (config: unknown) => {
        configs.push(config);
        return {};
      },
    } as unknown as Kafka;

    createProducer(kafka, 12_000);

    assert.deepEqual(configs, [
      { "message.timeout.ms": 12_000, kafkaJS: { idempotent: true, acks: -1, allowAutoTopicCreation: false } },
    ]);
  });

  test("writes client logs through the service logger at their own level", () => {
    const { logger, lines } = recordingLogger();
    const log = kafkaLogger(logger).namespace("Consumer");

    log.error("broker down", { fac: "FAIL" });
    log.warn("slow broker");
    log.info("Consumer connected");
    log.debug("fetching");
    log.setLogLevel(KafkaJS.logLevel.ERROR);

    assert.deepEqual(
      lines.map((line) => [line.level, line.msg, line.component]),
      [
        [50, "broker down", "kafka"],
        [40, "slow broker", "kafka"],
        [30, "Consumer connected", "kafka"],
        [20, "fetching", "kafka"],
      ],
    );
    assert.equal(lines[0]?.fac, "FAIL");
  });
});
