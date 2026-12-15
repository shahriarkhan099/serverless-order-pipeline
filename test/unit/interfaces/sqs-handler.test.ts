import assert from "node:assert/strict";
import { describe, test } from "node:test";
import type { SQSEvent, SQSRecord } from "aws-lambda";
import type { ReserveStock } from "../../../src/application/reserve-stock.js";
import { createSqsHandler } from "../../../src/interfaces/lambda/sqs-handler.js";
import { anOrderPlaced } from "../../support/fixtures.js";
import { recordingLogger, silentLogger } from "../../support/logger.js";
import { finishedSpans, upstream } from "../../support/tracing.js";

const eventSourceARN = "arn:aws:sqs:eu-west-1:123456789012:inventory-order-events";

function sqsEvent(...bodies: string[]): SQSEvent {
  return {
    Records: bodies.map((body, index) => ({ messageId: `m-${index}`, body, eventSourceARN }) as SQSRecord),
  };
}

describe("createSqsHandler", () => {
  test("reserves each order and reports only the records that failed", async () => {
    const ok = anOrderPlaced();
    const failing = anOrderPlaced();
    const reserved: string[] = [];
    const reserve: ReserveStock = (orderId) => {
      if (orderId === failing.data.orderId) return Promise.reject(new Error("throttled"));
      reserved.push(orderId);
      return Promise.resolve("confirmed");
    };

    const response = await createSqsHandler(
      reserve,
      silentLogger,
    )(sqsEvent(JSON.stringify(ok), JSON.stringify(failing)));

    assert.deepEqual(reserved, [ok.data.orderId]);
    assert.deepEqual(response, { batchItemFailures: [{ itemIdentifier: "m-1" }] });
  });

  test("sends events for unknown orders towards the dead-letter queue", async () => {
    const { logger, lines } = recordingLogger();

    const response = await createSqsHandler(
      () => Promise.resolve("unknown_order"),
      logger,
    )(sqsEvent(JSON.stringify(anOrderPlaced())));

    assert.deepEqual(response, { batchItemFailures: [{ itemIdentifier: "m-0" }] });
    assert.equal(lines.at(-1)?.msg, "order event names an unknown order");
  });

  test("skips other event types and sends malformed bodies towards the dead-letter queue", async () => {
    const { logger, lines } = recordingLogger();
    const reserve: ReserveStock = () => Promise.reject(new Error("must not reserve"));

    const response = await createSqsHandler(reserve, logger)(sqsEvent('{"type":"order.confirmed"}', "not json"));

    assert.deepEqual(response, { batchItemFailures: [{ itemIdentifier: "m-1" }] });
    assert.deepEqual(
      lines.map((line) => line.msg),
      ["ignored order event", "malformed order event"],
    );
  });

  test("reserves each order in a consumer span named after its queue", async () => {
    finishedSpans.reset();

    await createSqsHandler(
      () => Promise.resolve("confirmed"),
      silentLogger,
    )(sqsEvent(JSON.stringify({ ...anOrderPlaced(), traceparent: upstream.traceparent })));

    const [span = assert.fail("no span")] = finishedSpans.getFinishedSpans();
    assert.deepEqual(
      [span.name, span.attributes["messaging.system"], span.parentSpanContext?.spanId],
      ["process inventory-order-events", "aws_sqs", upstream.spanId],
    );
  });
});
