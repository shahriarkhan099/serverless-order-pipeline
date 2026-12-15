import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { DataPointType, MetricReader, type MetricData } from "@opentelemetry/sdk-metrics";
import { EmfMetrics } from "../../../src/infrastructure/telemetry/emf-metrics.js";
import { createTelemetry } from "../../../src/infrastructure/telemetry/otel.js";

class CollectingReader extends MetricReader {
  protected override onForceFlush(): Promise<void> {
    return Promise.resolve();
  }

  protected override onShutdown(): Promise<void> {
    return Promise.resolve();
  }

  async metrics(): Promise<MetricData[]> {
    const { resourceMetrics } = await this.collect();
    return resourceMetrics.scopeMetrics.flatMap((scope) => scope.metrics);
  }
}

describe("OpenTelemetry metrics", () => {
  test("records counters and second-based histograms under the service resource", async () => {
    const reader = new CollectingReader();
    const telemetry = createTelemetry("order-api", { otlpEndpoint: undefined }, [reader]);

    telemetry.metrics.count("outbox.events.published", 3);
    telemetry.metrics.count("outbox.events.published", 2);
    telemetry.metrics.duration("http.server.request.duration", 0.02, { "http.route": "/orders" });
    telemetry.metrics.duration("http.server.request.duration", 0.3, { "http.route": "/orders" });

    const { resourceMetrics } = await reader.collect();
    assert.equal(resourceMetrics.resource.attributes["service.name"], "order-api");

    const [counter, histogram] = await reader.metrics();
    assert.equal(counter?.dataPointType, DataPointType.SUM);
    assert.equal(counter.dataPoints[0]?.value, 5);
    assert.equal(histogram?.dataPointType, DataPointType.HISTOGRAM);
    assert.equal(histogram.descriptor.unit, "s");
    const [point = assert.fail("no histogram point")] = histogram.dataPoints;
    assert.deepEqual(point.attributes, { "http.route": "/orders" });
    assert.equal(point.value.count, 2);
    assert.ok(point.value.buckets.boundaries.includes(0.025));

    await telemetry.shutdown();
  });

  test("records the last value of a gauge", async () => {
    const reader = new CollectingReader();
    const telemetry = createTelemetry("order-outbox-relay", { otlpEndpoint: undefined }, [reader]);

    telemetry.metrics.gauge("outbox.oldest_pending.age", 12.5);
    telemetry.metrics.gauge("outbox.oldest_pending.age", 3);

    const [gauge] = await reader.metrics();
    assert.equal(gauge?.dataPointType, DataPointType.GAUGE);
    assert.equal(gauge.dataPoints[0]?.value, 3);
    await telemetry.shutdown();
  });
});

describe("EmfMetrics", () => {
  test("writes one embedded metric document per measurement with attributes as dimensions", (t) => {
    const written: string[] = [];
    const write = t.mock.method(process.stdout, "write", (chunk: string | Uint8Array) => {
      written.push(chunk.toString());
      return true;
    });
    const metrics = new EmfMetrics({ namespace: "OrderPipeline", serviceName: "inventory-reservation" });

    metrics.count("inventory.reservations", 1, { outcome: "reserved" });
    metrics.duration("reservation.duration", 0.05);
    metrics.gauge("reservation.backlog", 7);
    write.mock.restore();

    const [count, duration, gauge] = written.map(
      (line) => JSON.parse(line) as Record<string, unknown> & { _aws: { CloudWatchMetrics: unknown[] } },
    );
    assert.equal(count?.["inventory.reservations"], 1);
    assert.equal(count.outcome, "reserved");
    assert.deepEqual(count._aws.CloudWatchMetrics, [
      {
        Namespace: "OrderPipeline",
        Dimensions: [["service", "outcome"]],
        Metrics: [{ Name: "inventory.reservations", Unit: "Count" }],
      },
    ]);
    assert.deepEqual(duration?._aws.CloudWatchMetrics, [
      {
        Namespace: "OrderPipeline",
        Dimensions: [["service"]],
        Metrics: [{ Name: "reservation.duration", Unit: "Seconds" }],
      },
    ]);
    assert.deepEqual(gauge?._aws.CloudWatchMetrics, [
      {
        Namespace: "OrderPipeline",
        Dimensions: [["service"]],
        Metrics: [{ Name: "reservation.backlog", Unit: "None" }],
      },
    ]);
  });
});
