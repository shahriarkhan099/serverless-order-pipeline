import { randomUUID } from "node:crypto";
import type { OrderEventData } from "../../src/domain/order-events.js";
import type { OrderPlaced } from "../../src/interfaces/messaging/order-events.js";

export function anOrderPlaced(data: Partial<OrderEventData> = {}): OrderPlaced {
  const orderId = data.orderId ?? randomUUID();
  return {
    specversion: "1.0",
    id: randomUUID(),
    source: "/order-pipeline",
    type: "order.placed",
    subject: orderId,
    time: "2026-12-14T10:00:00.000Z",
    data: { orderId, customerId: "customer-1", sku: "mug", qty: 1, ...data },
  };
}
