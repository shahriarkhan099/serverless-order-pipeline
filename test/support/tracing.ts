import { InMemorySpanExporter, SimpleSpanProcessor } from "@opentelemetry/sdk-trace";
import { registerTracing } from "../../src/infrastructure/telemetry/otel.js";

/** Spans the code under test has ended. Importing this module makes tracing real for the whole test file. */
export const finishedSpans = new InMemorySpanExporter();
registerTracing("test", new SimpleSpanProcessor({ exporter: finishedSpans }));

/** What an upstream service sends: trace 4bf9…4736, parent span 00f0…02b7, sampled. */
export const upstream = {
  traceId: "4bf92f3577b34da6a3ce929d0e0e4736",
  spanId: "00f067aa0ba902b7",
  traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
  tracestate: "vendor=opaque",
};
