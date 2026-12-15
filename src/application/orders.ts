import { createHash } from "node:crypto";
import { parseNewOrder, type NewOrder, type Order } from "../domain/order.js";
import type { OrderRepository } from "./ports.js";

export class IdempotencyKeyReusedError extends Error {
  override readonly name = "IdempotencyKeyReusedError";

  constructor() {
    super("idempotency key was already used for a different order");
  }
}

export type OrderService = ReturnType<typeof orderService>;

export function orderService(repository: OrderRepository) {
  return {
    async place(
      customerId: string,
      input: unknown,
      idempotencyKey: string,
    ): Promise<{ order: Order; created: boolean }> {
      const order = parseNewOrder(customerId, input);
      const result = await repository.place(order, { key: idempotencyKey, fingerprint: fingerprint(order) });
      if (result.status === "conflict") throw new IdempotencyKeyReusedError();
      return { order: result.order, created: result.status === "created" };
    },

    /** Another customer's order is reported as missing, so order ids cannot be probed. */
    async find(customerId: string, id: string): Promise<Order | null> {
      const order = await repository.findById(id);
      return order?.customerId === customerId ? order : null;
    },
  };
}

// The customer_scoped_orders migration backfills existing rows with the same formula.
function fingerprint({ sku, qty }: NewOrder): string {
  return createHash("sha256")
    .update(JSON.stringify([sku, qty]))
    .digest("hex");
}
