import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { IdempotencyKeyReusedError, orderService } from "../../../src/application/orders.js";
import { InvalidOrderError } from "../../../src/domain/order.js";
import { InMemoryOrders } from "../../support/fakes.js";

const mug = { sku: "mug", qty: 1 };

describe("orderService", () => {
  test("creates an order once and replays it for the same key and request", async () => {
    const orders = orderService(new InMemoryOrders());

    const first = await orders.place("customer-1", mug, "key-1");
    const replay = await orders.place("customer-1", { ...mug, sku: " mug " }, "key-1");

    assert.equal(first.created, true);
    assert.equal(replay.created, false);
    assert.equal(replay.order.id, first.order.id);
    assert.deepEqual(await orders.find("customer-1", first.order.id), first.order);
  });

  test("refuses a reused key with a different request", async () => {
    const orders = orderService(new InMemoryOrders());
    await orders.place("customer-1", mug, "key-1");

    await assert.rejects(orders.place("customer-1", { ...mug, qty: 2 }, "key-1"), IdempotencyKeyReusedError);
  });

  test("scopes keys to the customer", async () => {
    const orders = orderService(new InMemoryOrders());
    const first = await orders.place("customer-1", mug, "key-1");
    const other = await orders.place("customer-2", mug, "key-1");

    assert.equal(other.created, true);
    assert.notEqual(other.order.id, first.order.id);
  });

  test("shows an order only to the customer who placed it", async () => {
    const orders = orderService(new InMemoryOrders());
    const { order } = await orders.place("customer-1", mug, "key-1");

    assert.equal(await orders.find("customer-2", order.id), null);
    assert.equal(await orders.find("customer-1", "missing"), null);
  });

  test("validates before touching the repository", async () => {
    const orders = orderService({
      place: () => Promise.reject(new Error("must not be called")),
      findById: () => Promise.resolve(null),
      settle: () => Promise.reject(new Error("must not be called")),
    });
    await assert.rejects(orders.place("customer-1", { ...mug, qty: -1 }, "key-1"), InvalidOrderError);
  });
});
