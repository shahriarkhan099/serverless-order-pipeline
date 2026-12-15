import type {
  Idempotency,
  MetricAttributes,
  Metrics,
  OrderRepository,
  PlaceOrderResult,
} from "../../src/application/ports.js";
import type { NewOrder, Order, Settlement } from "../../src/domain/order.js";

export class InMemoryOrders implements OrderRepository {
  private readonly rows = new Map<string, { order: Order; fingerprint: string }>();

  place(order: NewOrder, { key, fingerprint }: Idempotency): Promise<PlaceOrderResult> {
    const scope = `${order.customerId}:${key}`;
    const existing = this.rows.get(scope);
    if (existing) {
      return Promise.resolve(
        existing.fingerprint === fingerprint ? { status: "replayed", order: existing.order } : { status: "conflict" },
      );
    }
    const created: Order = {
      ...order,
      id: `order-${this.rows.size + 1}`,
      status: "pending",
      rejectionReason: null,
      createdAt: new Date(),
      settledAt: null,
    };
    this.rows.set(scope, { order: created, fingerprint });
    return Promise.resolve({ status: "created", order: created });
  }

  findById(id: string): Promise<Order | null> {
    return Promise.resolve(this.rowFor(id)?.order ?? null);
  }

  settle(id: string, settlement: Settlement): Promise<boolean> {
    const row = this.rowFor(id);
    if (row?.order.status !== "pending") return Promise.resolve(false);
    row.order = {
      ...row.order,
      status: settlement.status,
      rejectionReason: settlement.status === "rejected" ? settlement.reason : null,
      settledAt: new Date(),
    };
    return Promise.resolve(true);
  }

  private rowFor(id: string) {
    return [...this.rows.values()].find((candidate) => candidate.order.id === id);
  }
}

export type RecordedMetric = {
  kind: "count" | "duration" | "gauge";
  name: string;
  value: number;
  attributes: MetricAttributes;
};

export class RecordingMetrics implements Metrics {
  readonly recorded: RecordedMetric[] = [];

  count(name: string, value: number, attributes: MetricAttributes = {}): void {
    this.recorded.push({ kind: "count", name, value, attributes });
  }

  duration(name: string, seconds: number, attributes: MetricAttributes = {}): void {
    this.recorded.push({ kind: "duration", name, value: seconds, attributes });
  }

  gauge(name: string, value: number, attributes: MetricAttributes = {}): void {
    this.recorded.push({ kind: "gauge", name, value, attributes });
  }
}
