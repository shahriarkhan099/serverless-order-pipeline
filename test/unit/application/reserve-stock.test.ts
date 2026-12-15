import assert from "node:assert/strict";
import { describe, test } from "node:test";
import type {
  Inventory,
  OrderRepository,
  ReservationOutcome,
  StockReservation,
} from "../../../src/application/ports.js";
import { stockReservation } from "../../../src/application/reserve-stock.js";
import type { Order } from "../../../src/domain/order.js";
import { InMemoryOrders, RecordingMetrics } from "../../support/fakes.js";

function inventoryAnswering(outcome: ReservationOutcome): Inventory & { requested: StockReservation[] } {
  const requested: StockReservation[] = [];
  return {
    requested,
    reserve: (reservation) => {
      requested.push(reservation);
      return Promise.resolve(outcome);
    },
  };
}

async function aPendingOrder(orders: InMemoryOrders): Promise<Order> {
  const result = await orders.place({ customerId: "customer-1", sku: "lamp", qty: 3 }, { key: "k", fingerprint: "f" });
  assert.ok(result.status === "created");
  return result.order;
}

describe("stockReservation", () => {
  test("confirms a pending order once its stored quantity is reserved", async () => {
    const orders = new InMemoryOrders();
    const inventory = inventoryAnswering("reserved");
    const metrics = new RecordingMetrics();
    const order = await aPendingOrder(orders);

    assert.equal(await stockReservation(orders, inventory, metrics)(order.id), "confirmed");

    assert.deepEqual(inventory.requested, [{ orderId: order.id, sku: "lamp", qty: 3 }]);
    assert.equal((await orders.findById(order.id))?.status, "confirmed");
    assert.deepEqual(metrics.recorded, [
      { kind: "count", name: "inventory.reservations", value: 1, attributes: { result: "confirmed" } },
    ]);
  });

  test("rejects a pending order the inventory cannot fill", async () => {
    const orders = new InMemoryOrders();
    const order = await aPendingOrder(orders);

    const result = await stockReservation(orders, inventoryAnswering("out_of_stock"), new RecordingMetrics())(order.id);

    assert.equal(result, "rejected");
    const settled = await orders.findById(order.id);
    assert.deepEqual([settled?.status, settled?.rejectionReason], ["rejected", "out_of_stock"]);
  });

  test("leaves settled and unknown orders alone", async () => {
    const orders = new InMemoryOrders();
    const inventory = inventoryAnswering("reserved");
    const metrics = new RecordingMetrics();
    const reserve = stockReservation(orders, inventory, metrics);
    const order = await aPendingOrder(orders);
    await reserve(order.id);

    assert.equal(await reserve(order.id), "already_settled");
    assert.equal(await reserve("missing"), "unknown_order");

    assert.equal(inventory.requested.length, 1);
    assert.deepEqual(
      metrics.recorded.map(({ attributes }) => attributes.result),
      ["confirmed", "already_settled", "unknown_order"],
    );
  });

  test("reports an order settled concurrently by another delivery as already settled", async () => {
    const order = await aPendingOrder(new InMemoryOrders());
    const racing: OrderRepository = {
      place: () => Promise.reject(new Error("unused")),
      findById: () => Promise.resolve(order),
      settle: () => Promise.resolve(false),
    };

    assert.equal(
      await stockReservation(racing, inventoryAnswering("reserved"), new RecordingMetrics())(order.id),
      "already_settled",
    );
  });

  test("keeps the order pending and counts the failure when the reservation fails", async () => {
    const orders = new InMemoryOrders();
    const metrics = new RecordingMetrics();
    const order = await aPendingOrder(orders);
    const failing: Inventory = { reserve: () => Promise.reject(new Error("throttled")) };

    await assert.rejects(stockReservation(orders, failing, metrics)(order.id), /throttled/);

    assert.equal((await orders.findById(order.id))?.status, "pending");
    assert.deepEqual(metrics.recorded, [
      { kind: "count", name: "inventory.reservations", value: 1, attributes: { result: "failed" } },
    ]);
  });
});
