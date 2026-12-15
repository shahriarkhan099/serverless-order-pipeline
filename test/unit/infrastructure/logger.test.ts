import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { context, INVALID_SPAN_CONTEXT, trace } from "@opentelemetry/api";
import { createLogger } from "../../../src/infrastructure/logger.js";
import { tracer } from "../../../src/shared/tracing.js";
import "../../support/tracing.js";

function capturingLogger() {
  const lines: Record<string, unknown>[] = [];
  const logger = createLogger(
    { service: "order-api", level: "info" },
    { write: (line) => void lines.push(JSON.parse(line) as Record<string, unknown>) },
  );
  return { logger, lines };
}

describe("createLogger", () => {
  test("adds the active span's ids to each line, and nothing outside a valid span", () => {
    const { logger, lines } = capturingLogger();

    logger.info("outside");
    const ids = tracer.startActiveSpan("work", (span) => {
      logger.info("inside");
      span.end();
      return { trace_id: span.spanContext().traceId, span_id: span.spanContext().spanId };
    });
    context.with(trace.setSpanContext(context.active(), INVALID_SPAN_CONTEXT), () => logger.info("invalid"));

    const [outside, inside, invalid] = lines;
    assert.deepEqual([outside?.trace_id, invalid?.trace_id], [undefined, undefined]);
    assert.deepEqual({ trace_id: inside?.trace_id, span_id: inside?.span_id }, ids);
  });

  test("redacts credentials", () => {
    const { logger, lines } = capturingLogger();

    logger.info({ req: { headers: { authorization: "Bearer secret", cookie: "session=secret" } } }, "request");

    assert.equal(JSON.stringify(lines[0]).includes("secret"), false);
    assert.deepEqual([lines[0]?.service, lines[0]?.level], ["order-api", "info"]);
  });
});
