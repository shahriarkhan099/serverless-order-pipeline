import type { Idempotency, OrderRepository, PlaceOrderResult } from "../../application/ports.js";
import {
  ORDER_CONFIRMED,
  ORDER_PLACED,
  ORDER_REJECTED,
  type OrderEventData,
  type OrderRejectedData,
} from "../../domain/order-events.js";
import type { NewOrder, Order, Settlement } from "../../domain/order.js";
import { currentTraceContext } from "../../shared/tracing.js";
import { isUniqueViolation, type PrismaClient } from "./client.js";

const columns = {
  id: true,
  customerId: true,
  sku: true,
  qty: true,
  status: true,
  rejectionReason: true,
  createdAt: true,
  settledAt: true,
} as const;

export class PrismaOrderRepository implements OrderRepository {
  constructor(private readonly db: PrismaClient) {}

  async place(order: NewOrder, { key, fingerprint }: Idempotency): Promise<PlaceOrderResult> {
    try {
      const created = await this.db.$transaction(async (tx) => {
        const row = await tx.order.create({
          data: { ...order, idempotencyKey: key, requestHash: fingerprint },
          select: columns,
        });
        await tx.outbox.create({
          data: { aggregateId: row.id, type: ORDER_PLACED, payload: eventData(row), ...currentTraceContext() },
        });
        return row;
      });
      return { status: "created", order: created };
    } catch (error) {
      if (!isUniqueViolation(error)) throw error;
      // The competing insert has committed by the time Postgres reports the violation, so the row is visible.
      const { requestHash, ...existing } = await this.db.order.findUniqueOrThrow({
        where: { idempotency: { customerId: order.customerId, idempotencyKey: key } },
        select: { ...columns, requestHash: true },
      });
      return requestHash === fingerprint ? { status: "replayed", order: existing } : { status: "conflict" };
    }
  }

  findById(id: string): Promise<Order | null> {
    return this.db.order.findUnique({ where: { id }, select: columns });
  }

  // The status condition makes concurrent settlements of one order queue on its row lock, and only the first matches.
  settle(id: string, settlement: Settlement): Promise<boolean> {
    return this.db.$transaction(async (tx) => {
      const [order] = await tx.order.updateManyAndReturn({
        where: { id, status: "pending" },
        data: {
          status: settlement.status,
          rejectionReason: settlement.status === "rejected" ? settlement.reason : null,
          settledAt: new Date(),
        },
        select: columns,
      });
      if (!order) return false;
      await tx.outbox.create({
        data: { aggregateId: id, ...settlementEvent(order, settlement), ...currentTraceContext() },
      });
      return true;
    });
  }
}

function eventData({ id, customerId, sku, qty }: Order): OrderEventData {
  return { orderId: id, customerId, sku, qty };
}

function settlementEvent(order: Order, settlement: Settlement) {
  if (settlement.status === "confirmed") return { type: ORDER_CONFIRMED, payload: eventData(order) };
  const payload: OrderRejectedData = { ...eventData(order), reason: settlement.reason };
  return { type: ORDER_REJECTED, payload };
}
