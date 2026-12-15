import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, beforeEach, describe, test } from "node:test";
import { PrismaOrderRepository } from "../../src/infrastructure/prisma/order-repository.js";
import { tracer } from "../../src/shared/tracing.js";
import { createTestDatabase, resetDatabase } from "../support/database.js";
import "../support/tracing.js";

const db = createTestDatabase();
const orders = new PrismaOrderRepository(db);
const mug = { customerId: "customer-1", sku: "mug", qty: 2 };
const key = { key: "key-1", fingerprint: "hash-a" };

beforeEach(() => resetDatabase(db));
after(() => db.$disconnect());

describe("PrismaOrderRepository", () => {
  test("stores the order and its order.placed event together", async () => {
    const result = await orders.place(mug, key);
    assert.ok(result.status === "created");

    assert.match(result.order.id, /^[0-9a-f]{8}-[0-9a-f]{4}-7/);
    assert.deepEqual([result.order.status, result.order.settledAt], ["pending", null]);
    const [event] = await db.outbox.findMany();
    assert.equal(event?.aggregateId, result.order.id);
    assert.equal(event.type, "order.placed");
    assert.deepEqual(event.payload, { orderId: result.order.id, ...mug });
    assert.equal(event.publishedAt, null);
  });

  test("stamps each outbox event with the trace that wrote it", async () => {
    const inSpan = (name: string, work: () => Promise<unknown>) =>
      tracer.startActiveSpan(name, async (span) => {
        await work();
        span.end();
        return `00-${span.spanContext().traceId}-${span.spanContext().spanId}-01`;
      });
    let id = "";
    const placedBy = await inSpan("POST /orders", async () => {
      const placed = await orders.place(mug, key);
      assert.ok(placed.status === "created");
      id = placed.order.id;
    });
    const settledBy = await inSpan("process orders.events", () => orders.settle(id, { status: "confirmed" }));

    const events = await db.outbox.findMany({ orderBy: { id: "asc" } });
    assert.deepEqual(
      events.map((event) => [event.type, event.traceparent]),
      [
        ["order.placed", placedBy],
        ["order.confirmed", settledBy],
      ],
    );
  });

  test("replays the stored order for the same key and fingerprint, and conflicts otherwise", async () => {
    const created = await orders.place(mug, key);
    const replayed = await orders.place(mug, key);
    const conflict = await orders.place({ ...mug, qty: 3 }, { ...key, fingerprint: "hash-b" });

    assert.ok(created.status === "created" && replayed.status === "replayed");
    assert.deepEqual(replayed.order, created.order);
    assert.deepEqual(conflict, { status: "conflict" });
    assert.equal(await db.outbox.count(), 1);
  });

  test("ends concurrent requests with the same key as one order and one event", async () => {
    const results = await Promise.all(Array.from({ length: 8 }, () => orders.place(mug, key)));

    assert.deepEqual(results.map((result) => result.status).sort(), ["created", ...Array<string>(7).fill("replayed")]);
    assert.equal(await db.order.count(), 1);
    assert.equal(await db.outbox.count(), 1);
  });

  test("keeps the same key independent across customers", async () => {
    await orders.place(mug, key);
    const other = await orders.place({ ...mug, customerId: "customer-2" }, key);
    assert.equal(other.status, "created");
  });

  test("finds an order by id", async () => {
    const created = await orders.place(mug, key);
    assert.ok(created.status === "created");
    assert.deepEqual(await orders.findById(created.order.id), created.order);
    assert.equal(await orders.findById(randomUUID()), null);
  });

  test("settles a pending order once and stores its order.confirmed event", async () => {
    const placed = await orders.place(mug, key);
    assert.ok(placed.status === "created");
    const { id } = placed.order;

    assert.equal(await orders.settle(id, { status: "confirmed" }), true);
    assert.equal(await orders.settle(id, { status: "rejected", reason: "out_of_stock" }), false);

    const settled = await orders.findById(id);
    assert.deepEqual([settled?.status, settled?.rejectionReason], ["confirmed", null]);
    assert.ok(settled?.settledAt instanceof Date);
    const events = await db.outbox.findMany({ orderBy: { id: "asc" } });
    assert.deepEqual(
      events.map((event) => [event.type, event.aggregateId, event.payload]),
      [
        ["order.placed", id, { orderId: id, ...mug }],
        ["order.confirmed", id, { orderId: id, ...mug }],
      ],
    );
  });

  test("records why an order was rejected, on the order and in its event", async () => {
    const placed = await orders.place(mug, key);
    assert.ok(placed.status === "created");
    const { id } = placed.order;

    assert.equal(await orders.settle(id, { status: "rejected", reason: "out_of_stock" }), true);

    assert.equal((await orders.findById(id))?.rejectionReason, "out_of_stock");
    const event = await db.outbox.findFirstOrThrow({ where: { type: "order.rejected" } });
    assert.deepEqual(event.payload, { orderId: id, ...mug, reason: "out_of_stock" });
  });

  test("lets exactly one of several concurrent settlements through", async () => {
    const placed = await orders.place(mug, key);
    assert.ok(placed.status === "created");

    const results = await Promise.all(
      Array.from({ length: 6 }, (_, index) =>
        orders.settle(
          placed.order.id,
          index % 2 ? { status: "confirmed" } : { status: "rejected", reason: "out_of_stock" },
        ),
      ),
    );

    assert.equal(results.filter(Boolean).length, 1);
    assert.equal(await db.outbox.count({ where: { type: { not: "order.placed" } } }), 1);
  });

  test("settles nothing for an unknown order", async () => {
    assert.equal(await orders.settle(randomUUID(), { status: "confirmed" }), false);
    assert.equal(await db.outbox.count(), 0);
  });

  test("keeps status, reason and settlement time consistent in the schema itself", async () => {
    const placed = await orders.place(mug, key);
    assert.ok(placed.status === "created");
    const where = { id: placed.order.id };

    await assert.rejects(db.order.update({ where, data: { status: "confirmed" } }), /orders_settled_once_not_pending/);
    await assert.rejects(
      db.order.update({ where, data: { status: "confirmed", settledAt: new Date(), rejectionReason: "out_of_stock" } }),
      /orders_reason_only_when_rejected/,
    );
  });

  test("lets unexpected database errors through", async () => {
    await assert.rejects(orders.place({ ...mug, qty: 0 }, key), /orders_qty_positive/);
  });
});
