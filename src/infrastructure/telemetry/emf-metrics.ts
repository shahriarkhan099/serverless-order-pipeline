import { MetricUnit, Metrics as PowertoolsMetrics } from "@aws-lambda-powertools/metrics";
import type { MetricAttributes, Metrics } from "../../application/ports.js";

type Unit = (typeof MetricUnit)[keyof typeof MetricUnit];

/** CloudWatch Embedded Metric Format for Lambda. Each metric is flushed as it is recorded, so a failed invocation keeps its metrics. */
export class EmfMetrics implements Metrics {
  private readonly emitter: PowertoolsMetrics;

  constructor(options: { namespace: string; serviceName: string }) {
    this.emitter = new PowertoolsMetrics(options);
  }

  count(name: string, value: number, attributes: MetricAttributes = {}): void {
    this.emit(name, MetricUnit.Count, value, attributes);
  }

  duration(name: string, seconds: number, attributes: MetricAttributes = {}): void {
    this.emit(name, MetricUnit.Seconds, seconds, attributes);
  }

  gauge(name: string, value: number, attributes: MetricAttributes = {}): void {
    this.emit(name, MetricUnit.NoUnit, value, attributes);
  }

  private emit(name: string, unit: Unit, value: number, attributes: MetricAttributes): void {
    const metric = this.emitter.singleMetric();
    for (const [key, dimension] of Object.entries(attributes)) metric.addDimension(key, dimension);
    metric.addMetric(name, unit, value);
  }
}
