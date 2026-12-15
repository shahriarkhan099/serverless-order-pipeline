import { context, propagation, trace, type Counter, type Gauge, type Histogram, type Meter } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { W3CTraceContextPropagator } from "@opentelemetry/core";
import { AggregationTemporalityPreference, OTLPMetricExporter } from "@opentelemetry/exporter-metrics-otlp-http";
import { OTLPTraceExporter } from "@opentelemetry/exporter-trace-otlp-http";
import { resourceFromAttributes } from "@opentelemetry/resources";
import { MeterProvider, PeriodicExportingMetricReader, type IMetricReader } from "@opentelemetry/sdk-metrics";
import { BatchSpanProcessor, TracerProvider, type SpanProcessor } from "@opentelemetry/sdk-trace";
import { ATTR_SERVICE_NAME } from "@opentelemetry/semantic-conventions";
import type { MetricAttributes, Metrics } from "../../application/ports.js";
import type { TelemetryConfig } from "../config.js";

// OpenTelemetry's recommended boundaries for request durations in seconds.
const DURATION_BUCKETS = [0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10];

export class OtelMetrics implements Metrics {
  private readonly counters = new Map<string, Counter>();
  private readonly histograms = new Map<string, Histogram>();
  private readonly gauges = new Map<string, Gauge>();

  constructor(private readonly meter: Meter) {}

  count(name: string, value: number, attributes?: MetricAttributes): void {
    let counter = this.counters.get(name);
    if (!counter) {
      counter = this.meter.createCounter(name);
      this.counters.set(name, counter);
    }
    counter.add(value, attributes);
  }

  duration(name: string, seconds: number, attributes?: MetricAttributes): void {
    let histogram = this.histograms.get(name);
    if (!histogram) {
      histogram = this.meter.createHistogram(name, {
        unit: "s",
        advice: { explicitBucketBoundaries: DURATION_BUCKETS },
      });
      this.histograms.set(name, histogram);
    }
    histogram.record(seconds, attributes);
  }

  gauge(name: string, value: number, attributes?: MetricAttributes): void {
    let gauge = this.gauges.get(name);
    if (!gauge) {
      gauge = this.meter.createGauge(name);
      this.gauges.set(name, gauge);
    }
    gauge.record(value, attributes);
  }
}

export type Telemetry = {
  metrics: Metrics;
  shutdown: () => Promise<void>;
};

/**
 * Without an OTLP endpoint the instruments still record, but nothing leaves the process and spans are no-ops.
 * With one, metrics and traces are both exported to it. Metrics are exported as deltas, so a gauge nobody recorded
 * since the last export is missing instead of repeating its last value, and an alarm can tell a stalled loop apart.
 */
export function createTelemetry(
  serviceName: string,
  { otlpEndpoint }: TelemetryConfig,
  extraReaders: IMetricReader[] = [],
): Telemetry {
  const collector = otlpEndpoint?.replace(/\/$/, "");
  const readers = collector
    ? [
        new PeriodicExportingMetricReader({
          exporter: new OTLPMetricExporter({
            url: `${collector}/v1/metrics`,
            temporalityPreference: AggregationTemporalityPreference.DELTA,
          }),
        }),
      ]
    : [];
  const meterProvider = new MeterProvider({
    resource: resourceFromAttributes({ [ATTR_SERVICE_NAME]: serviceName }),
    readers: [...readers, ...extraReaders],
  });
  const tracerProvider = collector
    ? registerTracing(
        serviceName,
        new BatchSpanProcessor({ exporter: new OTLPTraceExporter({ url: `${collector}/v1/traces` }) }),
      )
    : undefined;
  return {
    metrics: new OtelMetrics(meterProvider.getMeter(serviceName)),
    shutdown: async () => {
      await Promise.all([meterProvider.shutdown(), tracerProvider?.shutdown()]);
    },
  };
}

/** Makes spans started through the OpenTelemetry API real, and carries them across async calls and W3C headers. */
export function registerTracing(serviceName: string, processor: SpanProcessor): TracerProvider {
  const provider = new TracerProvider({
    resource: resourceFromAttributes({ [ATTR_SERVICE_NAME]: serviceName }),
    spanProcessors: [processor],
  });
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  propagation.setGlobalPropagator(new W3CTraceContextPropagator());
  trace.setGlobalTracerProvider(provider);
  return provider;
}
