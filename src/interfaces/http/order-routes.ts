import express, { Router } from "express";
import { z } from "zod";
import type { OrderService } from "../../application/orders.js";
import type { Order } from "../../domain/order.js";
import { callerOf } from "./authenticate.js";
import { parseHeader } from "./errors.js";
import { sendProblem } from "./problem.js";

// Printable ASCII without spaces, so a key is safe to store, log and compare byte for byte.
const idempotencyKey = z
  .string({ error: "is required" })
  .regex(/^[\x21-\x7e]{1,255}$/, "must be 1 to 255 visible ASCII characters");
const orderId = z.uuid();

export function orderRoutes(orders: OrderService): Router {
  const router = Router();

  router.post("/orders", express.json({ limit: "16kb" }), async (req, res) => {
    const key = parseHeader(idempotencyKey, req, "Idempotency-Key");
    const { order, created } = await orders.place(callerOf(req).id, req.body, key);
    if (created) res.status(201).location(`/orders/${order.id}`);
    else res.set("Idempotent-Replayed", "true");
    res.json(toResponse(order));
  });

  router.get("/orders/:id", async (req, res) => {
    const id = orderId.safeParse(req.params.id);
    const order = id.success ? await orders.find(callerOf(req).id, id.data) : null;
    if (order) res.json(toResponse(order));
    else sendProblem(res, 404);
  });

  return router;
}

function toResponse(order: Order) {
  return {
    id: order.id,
    customerId: order.customerId,
    sku: order.sku,
    qty: order.qty,
    status: order.status,
    ...(order.rejectionReason && { rejectionReason: order.rejectionReason }),
    createdAt: order.createdAt.toISOString(),
    ...(order.settledAt && { settledAt: order.settledAt.toISOString() }),
  };
}
