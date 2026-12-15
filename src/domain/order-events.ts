import type { RejectionReason } from "./order.js";

export const ORDER_PLACED = "order.placed";
export const ORDER_CONFIRMED = "order.confirmed";
export const ORDER_REJECTED = "order.rejected";

export type OrderEventType = typeof ORDER_PLACED | typeof ORDER_CONFIRMED | typeof ORDER_REJECTED;

/** Every order event carries the order, so a consumer never has to call back for it. */
export type OrderEventData = {
  orderId: string;
  customerId: string;
  sku: string;
  qty: number;
};

export type OrderRejectedData = OrderEventData & { reason: RejectionReason };
