import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, before, describe, test } from "node:test";
import { TransactionCanceledException } from "@aws-sdk/client-dynamodb";
import { GetCommand, PutCommand, type DynamoDBDocumentClient } from "@aws-sdk/lib-dynamodb";
import { createDocumentClient, DynamoInventory } from "../../src/infrastructure/dynamodb/inventory.js";
import { createTestTables, type TestTables } from "../support/dynamodb.js";

let fixture: TestTables;
let inventory: DynamoInventory;
const client = createDocumentClient(process.env.DYNAMODB_ENDPOINT);
const now = new Date("2026-12-14T10:00:00.000Z");

before(async () => {
  fixture = await createTestTables();
  inventory = new DynamoInventory(client, fixture.tables, () => now);
});
after(async () => {
  await fixture.drop();
  client.destroy();
});

async function available(sku: string): Promise<unknown> {
  const { Item } = await client.send(new GetCommand({ TableName: fixture.tables.stock, Key: { sku } }));
  return Item?.available;
}

async function reservationFor(orderId: string): Promise<unknown> {
  const { Item } = await client.send(new GetCommand({ TableName: fixture.tables.reservations, Key: { orderId } }));
  return Item;
}

function aSku(): string {
  return `sku-${randomUUID()}`;
}

describe("DynamoInventory", () => {
  test("reserves stock once per order, however often the event is delivered", async () => {
    const sku = aSku();
    await inventory.restock(sku, 5);
    const order = { orderId: randomUUID(), sku, qty: 2 };

    assert.equal(await inventory.reserve(order), "reserved");
    assert.equal(await inventory.reserve(order), "reserved");

    assert.equal(await available(sku), 3);
    assert.deepEqual(await reservationFor(order.orderId), {
      ...order,
      status: "reserved",
      createdAt: now.toISOString(),
    });
  });

  test("rejects an order it cannot fill and keeps the rejection after a restock", async () => {
    const sku = aSku();
    await inventory.restock(sku, 1);
    const order = { orderId: randomUUID(), sku, qty: 2 };

    assert.equal(await inventory.reserve(order), "out_of_stock");
    assert.equal(await inventory.restock(sku, 10), 11);
    assert.equal(await inventory.reserve(order), "out_of_stock");

    assert.equal(await available(sku), 11);
    assert.equal(((await reservationFor(order.orderId)) as { status: string }).status, "rejected");
  });

  test("reads back the outcome another delivery recorded while this one was rejecting the order", async () => {
    const order = { orderId: randomUUID(), sku: aSku(), qty: 1 };
    const send = client.send.bind(client) as (command: unknown) => Promise<unknown>;
    const racing = {
      send: async (command: unknown) => {
        if (command instanceof PutCommand) {
          const Item = { ...order, status: "reserved", createdAt: now.toISOString() };
          await send(new PutCommand({ TableName: fixture.tables.reservations, Item }));
        }
        return send(command);
      },
    } as unknown as DynamoDBDocumentClient;

    assert.equal(await new DynamoInventory(racing, fixture.tables).reserve(order), "reserved");
  });

  test("treats an unknown sku as out of stock", async () => {
    assert.equal(await inventory.reserve({ orderId: randomUUID(), sku: aSku(), qty: 1 }), "out_of_stock");
  });

  test("sells exactly the stock there is to concurrent orders, once conflicts are redelivered", async () => {
    const sku = aSku();
    await inventory.restock(sku, 3);
    const conflicts: unknown[] = [];

    // Concurrent transactions on one item can be cancelled with TransactionConflict. Nothing is written then, and the
    // queue or the consumer delivers the event again, which this loop stands in for.
    const reserveUntilDecided = async (order: { orderId: string; sku: string; qty: number }) => {
      for (let attempt = 1; ; attempt += 1) {
        try {
          return await inventory.reserve(order);
        } catch (error) {
          if (!(error instanceof TransactionCanceledException) || attempt === 20) throw error;
          conflicts.push(...(error.CancellationReasons ?? []).map((reason) => reason.Code));
        }
      }
    };

    const outcomes = await Promise.all(
      Array.from({ length: 10 }, () => reserveUntilDecided({ orderId: randomUUID(), sku, qty: 1 })),
    );

    const count = (wanted: string) => outcomes.filter((outcome) => outcome === wanted).length;
    assert.deepEqual([count("reserved"), count("out_of_stock")], [3, 7]);
    assert.equal(await available(sku), 0);
    assert.ok(
      conflicts.every((code) => code === "TransactionConflict" || code === "None"),
      String(conflicts),
    );
  });

  test("surfaces errors that are not business outcomes", async () => {
    const missing = new DynamoInventory(client, { stock: "missing-stock", reservations: "missing-reservations" });
    await assert.rejects(missing.reserve({ orderId: randomUUID(), sku: "mug", qty: 1 }), {
      name: "ResourceNotFoundException",
    });
  });
});
