import assert from "node:assert/strict";
import { afterEach, describe, mock, test } from "node:test";
import type { KafkaJS } from "@confluentinc/kafka-javascript";
import type { ReserveStock } from "../../../src/application/reserve-stock.js";
import { withBackoff } from "../../../src/interfaces/kafka/backoff.js";
import {
  createInventoryConsumer,
  handleOrderMessage,
  startInventoryConsumer,
} from "../../../src/interfaces/kafka/inventory-consumer.js";
import { anOrderPlaced } from "../../support/fixtures.js";
import { recordingLogger, silentLogger } from "../../support/logger.js";
import { finishedSpans, upstream } from "../../support/tracing.js";

type EachMessagePayload = KafkaJS.EachMessagePayload;

function payload(value: string | null, onPause: () => () => void = () => () => undefined): EachMessagePayload {
  return {
    topic: "orders.events",
    partition: 0,
    message: {
      key: null,
      value: value === null ? null : Buffer.from(value),
      deserializedKey: { key: null, error: null },
      deserializedValue: { value: null, error: null },
      offset: "7",
      timestamp: "0",
      attributes: 0,
      headers: {},
    },
    heartbeat: () => Promise.resolve(),
    pause: onPause,
  };
}

describe("handleOrderMessage", () => {
  test("reserves stock for the order an order.placed event names and logs the result with its offset", async () => {
    const { logger, lines } = recordingLogger();
    const reserved: string[] = [];
    const event = anOrderPlaced();

    await handleOrderMessage(
      payload(JSON.stringify(event)),
      (orderId) => {
        reserved.push(orderId);
        return Promise.resolve("confirmed");
      },
      logger,
    );

    assert.deepEqual(reserved, [event.data.orderId]);
    assert.deepEqual(
      [lines.at(-1)?.msg, lines.at(-1)?.offset, lines.at(-1)?.result],
      ["order event handled", "7", "confirmed"],
    );
  });

  test("skips other event types quietly, and malformed events and unknown orders with a warning", async () => {
    const { logger, lines } = recordingLogger();
    const fail: ReserveStock = () => Promise.reject(new Error("must not reserve"));

    await handleOrderMessage(payload(JSON.stringify({ type: "order.confirmed" })), fail, logger);
    await handleOrderMessage(payload(null), fail, logger);
    await handleOrderMessage(payload(JSON.stringify(anOrderPlaced())), () => Promise.resolve("unknown_order"), logger);

    assert.deepEqual(
      lines.map((line) => [line.level, line.msg]),
      [
        [20, "ignored order event"],
        [40, "dropped malformed order event"],
        [40, "dropped event for an unknown order"],
      ],
    );
  });

  test("reserves inside a consumer span that continues the trace of the order's placement", async () => {
    finishedSpans.reset();

    await handleOrderMessage(
      payload(JSON.stringify({ ...anOrderPlaced(), traceparent: upstream.traceparent })),
      () => Promise.resolve("confirmed"),
      silentLogger,
    );

    const [span = assert.fail("no span")] = finishedSpans.getFinishedSpans();
    assert.deepEqual(
      [span.name, span.attributes["messaging.system"], span.parentSpanContext?.spanId],
      ["process orders.events", "kafka", upstream.spanId],
    );
  });

  test("propagates a failed reservation so the offset is not committed", async () => {
    await assert.rejects(
      handleOrderMessage(
        payload(JSON.stringify(anOrderPlaced())),
        () => Promise.reject(new Error("throttled")),
        silentLogger,
      ),
      /throttled/,
    );
  });
});

describe("inventory consumer", () => {
  test("joins its group from the oldest retained event", () => {
    const configs: unknown[] = [];
    const kafka = {
      consumer: (config: unknown) => {
        configs.push(config);
        return {};
      },
    } as unknown as KafkaJS.Kafka;

    createInventoryConsumer(kafka, "inventory-reservation");

    assert.deepEqual(configs, [{ kafkaJS: { groupId: "inventory-reservation", fromBeginning: true } }]);
  });

  test("subscribes to the orders topic and backs off a partition whose message failed", async () => {
    const calls: string[] = [];
    let eachMessage: ((payload: EachMessagePayload) => Promise<void>) | undefined;
    const consumer = {
      connect: () => {
        calls.push("connect");
        return Promise.resolve();
      },
      subscribe: ({ topics }: { topics: string[] }) => {
        calls.push(`subscribe:${topics.join(",")}`);
        return Promise.resolve();
      },
      run: (config: { eachMessage: (payload: EachMessagePayload) => Promise<void> }) => {
        calls.push("run");
        eachMessage = config.eachMessage;
        return Promise.resolve();
      },
    } as unknown as KafkaJS.Consumer;

    await startInventoryConsumer(consumer, {
      topic: "orders.events",
      reserve: () => Promise.reject(new Error("throttled")),
      logger: silentLogger,
    });
    const failing = payload(JSON.stringify(anOrderPlaced()), () => {
      calls.push("pause");
      return () => undefined;
    });
    await assert.rejects(eachMessage?.(failing) ?? Promise.resolve(), /throttled/);

    assert.deepEqual(calls, ["connect", "subscribe:orders.events", "run", "pause"]);
  });
});

describe("withBackoff", () => {
  afterEach(() => mock.timers.reset());

  test("pauses a failing partition for a doubling delay and starts over after a success", async () => {
    mock.timers.enable({ apis: ["setTimeout"] });
    const events: string[] = [];
    let healthy = false;
    const handler = withBackoff(() => (healthy ? Promise.resolve() : Promise.reject(new Error("unavailable"))), {
      initialMs: 100,
      maxMs: 300,
    });
    const message = payload("{}", () => {
      events.push("pause");
      return () => events.push("resume");
    });

    const resumedAfter = async () => {
      await assert.rejects(handler(message), /unavailable/);
      let waited = 0;
      while (events.at(-1) !== "resume" && waited < 1_000) {
        mock.timers.tick(1);
        waited += 1;
      }
      return waited;
    };

    assert.deepEqual([await resumedAfter(), await resumedAfter(), await resumedAfter()], [100, 200, 300]);
    healthy = true;
    await handler(message);
    healthy = false;
    assert.equal(await resumedAfter(), 100);
  });

  test("tolerates a consumer that disconnected while the partition was paused", async () => {
    mock.timers.enable({ apis: ["setTimeout"] });
    const handler = withBackoff(() => Promise.reject(new Error("unavailable")));

    await assert.rejects(
      handler(
        payload("{}", () => () => {
          throw new Error("Resume can only be called while connected.");
        }),
      ),
      /unavailable/,
    );

    assert.doesNotThrow(() => mock.timers.tick(500));
  });
});
