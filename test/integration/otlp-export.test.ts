import assert from "node:assert/strict";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { describe, test } from "node:test";
import { createTelemetry } from "../../src/infrastructure/telemetry/otel.js";
import { tracer } from "../../src/shared/tracing.js";

type Resource = { attributes: { key: string; value: { stringValue?: string } }[] };

type ExportRequest = {
  resourceMetrics?: {
    resource: Resource;
    scopeMetrics: { metrics: { name: string; sum?: { aggregationTemporality: number } }[] }[];
  }[];
  resourceSpans?: { resource: Resource; scopeSpans: { spans: { name: string }[] }[] }[];
};

const serviceName = (resource: Resource | undefined) =>
  resource?.attributes.find(({ key }) => key === "service.name")?.value.stringValue;

describe("OTLP export", () => {
  test("flushes metrics and spans to the collector's endpoints on shutdown", async () => {
    const received = new Map<string | undefined, ExportRequest>();
    const collector = createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (chunk: Buffer) => chunks.push(chunk));
      req.on("end", () => {
        received.set(req.url, JSON.parse(Buffer.concat(chunks).toString()) as ExportRequest);
        res.writeHead(200, { "content-type": "application/json" }).end("{}");
      });
    });
    await new Promise<void>((resolve) => collector.listen(0, "127.0.0.1", resolve));
    const { port } = collector.address() as AddressInfo;

    const telemetry = createTelemetry("order-api", { otlpEndpoint: `http://127.0.0.1:${port}/` });
    telemetry.metrics.count("outbox.events.published", 1);
    tracer.startSpan("send orders.events").end();
    await telemetry.shutdown();
    collector.close();

    assert.deepEqual([...received.keys()].sort(), ["/v1/metrics", "/v1/traces"]);
    const [metrics] = received.get("/v1/metrics")?.resourceMetrics ?? [];
    assert.equal(serviceName(metrics?.resource), "order-api");
    const exported = metrics?.scopeMetrics.flatMap((scope) => scope.metrics) ?? [];
    assert.deepEqual(
      exported.map((metric) => metric.name),
      ["outbox.events.published"],
    );
    // OTLP's AGGREGATION_TEMPORALITY_DELTA.
    assert.equal(exported[0]?.sum?.aggregationTemporality, 1);
    const [spans] = received.get("/v1/traces")?.resourceSpans ?? [];
    assert.equal(serviceName(spans?.resource), "order-api");
    assert.deepEqual(
      spans?.scopeSpans.flatMap((scope) => scope.spans.map((span) => span.name)),
      ["send orders.events"],
    );
  });
});
