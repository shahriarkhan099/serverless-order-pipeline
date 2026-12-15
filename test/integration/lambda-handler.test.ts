import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, before, beforeEach, describe, test } from "node:test";
import type { Context, SQSEvent, SQSRecord } from "aws-lambda";
import { createReservation } from "../../src/bootstrap/inventory.js";
import { loadReservationConfig } from "../../src/infrastructure/config.js";
import { createDocumentClient, DynamoInventory } from "../../src/infrastructure/dynamodb/inventory.js";
import { PrismaOrderRepository } from "../../src/infrastructure/prisma/order-repository.js";
import { createTestDatabase, resetDatabase } from "../support/database.js";
import { createTestTables, type TestTables } from "../support/dynamodb.js";
import { RecordingMetrics } from "../support/fakes.js";
import { anOrderPlaced } from "../support/fixtures.js";

const db = createTestDatabase();
const orders = new PrismaOrderRepository(db);
const context = { awsRequestId: "req-1", functionName: "inventory-reservation" } as Context;
let fixture: TestTables;
let handler: (event: SQSEvent, context: Context) => Promise<{ batchItemFailures: unknown[] }>;

before(async () => {
  fixture = await createTestTables();
  Object.assign(process.env, {
    LOG_LEVEL: "silent",
    POWERTOOLS_METRICS_DISABLED: "true",
    STOCK_TABLE: fixture.tables.stock,
    RESERVATIONS_TABLE: fixture.tables.reservations,
  });
  ({ handler } = await import("../../src/bin/lambda/reservation.js"));
});
beforeEach(() => resetDatabase(db));
after(async () => {
  await fixture.drop();
  await db.$disconnect();
});

function sqsEvent(body: string): SQSEvent {
  const eventSourceARN = "arn:aws:sqs:eu-west-1:123456789012:inventory-order-events";
  return { Records: [{ messageId: "m-1", body, eventSourceARN } as SQSRecord] };
}

describe("Lambda entry", () => {
  test("confirms an order once when invoked the way the Lambda runtime calls it, including redelivery", async () => {
    const client = createDocumentClient(fixture.endpoint);
    const inventory = new DynamoInventory(client, fixture.tables);
    const sku = `sku-${randomUUID()}`;
    await inventory.restock(sku, 4);
    const placed = await orders.place({ customerId: "customer-1", sku, qty: 3 }, { key: "k", fingerprint: "f" });
    assert.ok(placed.status === "created");
    const body = JSON.stringify(anOrderPlaced({ orderId: placed.order.id, sku, qty: 3 }));

    assert.deepEqual(await handler(sqsEvent(body), context), { batchItemFailures: [] });
    assert.deepEqual(await handler(sqsEvent(body), context), { batchItemFailures: [] });

    assert.equal(await inventory.restock(sku, 0), 1);
    assert.equal((await orders.findById(placed.order.id))?.status, "confirmed");
    const events = await db.outbox.findMany({ orderBy: { id: "asc" } });
    assert.deepEqual(
      events.map((event) => event.type),
      ["order.placed", "order.confirmed"],
    );
    client.destroy();
  });

  test("hands an event for an unknown order back, so it ends in the dead-letter queue", async () => {
    const response = await handler(sqsEvent(JSON.stringify(anOrderPlaced())), context);

    assert.deepEqual(response, { batchItemFailures: [{ itemIdentifier: "m-1" }] });
  });
});

describe("createReservation", () => {
  test("wires the order database and the inventory from configuration and closes the pool", async () => {
    const metrics = new RecordingMetrics();
    const reservation = createReservation(loadReservationConfig(), metrics);

    assert.equal(await reservation.reserve(randomUUID()), "unknown_order");
    await reservation.close();

    assert.deepEqual(metrics.recorded[0]?.attributes, { result: "unknown_order" });
  });
});
