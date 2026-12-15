import type { Settlement } from "../domain/order.js";
import type { Inventory, Metrics, OrderRepository } from "./ports.js";

export type ReserveStockResult = "confirmed" | "rejected" | "already_settled" | "unknown_order";

export type ReserveStock = (orderId: string) => Promise<ReserveStockResult>;

/**
 * Reserves stock for a pending order, then confirms or rejects it. The stored order, not the event, decides what is
 * reserved. Every step is idempotent, so a redelivered event settles its order once and emits one outcome event.
 */
export function stockReservation(orders: OrderRepository, inventory: Inventory, metrics: Metrics): ReserveStock {
  async function reserve(orderId: string): Promise<ReserveStockResult> {
    const order = await orders.findById(orderId);
    if (!order) return "unknown_order";
    if (order.status !== "pending") return "already_settled";

    const outcome = await inventory.reserve({ orderId, sku: order.sku, qty: order.qty });
    const settlement: Settlement =
      outcome === "reserved" ? { status: "confirmed" } : { status: "rejected", reason: "out_of_stock" };
    return (await orders.settle(orderId, settlement)) ? settlement.status : "already_settled";
  }

  return async (orderId) => {
    try {
      const result = await reserve(orderId);
      metrics.count("inventory.reservations", 1, { result });
      return result;
    } catch (error) {
      metrics.count("inventory.reservations", 1, { result: "failed" });
      throw error;
    }
  };
}
