import assert from "node:assert/strict";
import { beforeEach, describe, test } from "node:test";
import { SpanKind, SpanStatusCode, trace } from "@opentelemetry/api";
import { currentTraceContext, traceProcess, traceSend, tracer } from "../../../src/shared/tracing.js";
import { finishedSpans, upstream } from "../../support/tracing.js";

const kafka = { system: "kafka", destination: "orders.events" };
const event = { id: "event-1", source: "/order-pipeline", type: "order.placed" };

function onlySpan() {
  const spans = finishedSpans.getFinishedSpans();
  assert.equal(spans.length, 1);
  return spans[0] ?? assert.fail("no span");
}

beforeEach(() => finishedSpans.reset());

describe("currentTraceContext", () => {
  test("is empty outside a span", () => {
    assert.deepEqual(currentTraceContext(), { traceparent: null, tracestate: null });
  });

  test("captures the active span as a sampled traceparent", () => {
    tracer.startActiveSpan("write", (span) => {
      const { traceId, spanId } = span.spanContext();
      assert.deepEqual(currentTraceContext(), { traceparent: `00-${traceId}-${spanId}-01`, tracestate: null });
      span.end();
    });
  });
});

describe("traceProcess", () => {
  test("continues the trace recorded on the event in a consumer span", async () => {
    const result = await traceProcess({ ...event, ...upstream }, kafka, () => {
      assert.equal(trace.getActiveSpan()?.spanContext().traceId, upstream.traceId);
      return Promise.resolve("done");
    });

    const span = onlySpan();
    assert.equal(result, "done");
    assert.deepEqual([span.name, span.kind], ["process orders.events", SpanKind.CONSUMER]);
    assert.deepEqual([span.spanContext().traceId, span.parentSpanContext?.spanId], [upstream.traceId, upstream.spanId]);
    assert.equal(span.spanContext().traceState?.get("vendor"), "opaque");
    assert.deepEqual(span.attributes, {
      "messaging.system": "kafka",
      "messaging.destination.name": "orders.events",
      "messaging.operation.type": "process",
      "messaging.message.id": "event-1",
      "cloudevents.event_id": "event-1",
      "cloudevents.event_source": "/order-pipeline",
      "cloudevents.event_type": "order.placed",
    });
  });

  test("starts a new trace for an event without one", async () => {
    await traceProcess(event, kafka, () => Promise.resolve());

    assert.equal(onlySpan().parentSpanContext, undefined);
  });

  test("marks the span failed and rethrows", async () => {
    await assert.rejects(
      traceProcess(event, kafka, () => Promise.reject(new Error("sns throttled"))),
      /sns throttled/,
    );

    const span = onlySpan();
    assert.equal(span.status.code, SpanStatusCode.ERROR);
    assert.equal(span.events[0]?.attributes?.["exception.message"], "sns throttled");
  });

  test("records a thrown value that is not an Error", async () => {
    // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors
    await assert.rejects(traceProcess(event, kafka, () => Promise.reject("timeout")));

    assert.equal(onlySpan().events[0]?.attributes?.["exception.message"], "timeout");
  });
});

describe("traceSend", () => {
  test("sends a batch in one producer span linked to every traced event", async () => {
    await traceSend(kafka, [upstream, {}, { traceparent: "not a traceparent" }], () => Promise.resolve());

    const span = onlySpan();
    assert.deepEqual([span.name, span.kind], ["send orders.events", SpanKind.PRODUCER]);
    assert.deepEqual(
      span.links.map((link) => link.context.spanId),
      [upstream.spanId],
    );
    assert.equal(span.attributes["messaging.batch.message_count"], 3);
    assert.equal(span.attributes["messaging.operation.type"], "send");
  });
});
