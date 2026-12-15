import assert from "node:assert/strict";
import { describe, test } from "node:test";
import {
  ConditionalCheckFailedException,
  TransactionCanceledException,
  type CancellationReason,
} from "@aws-sdk/client-dynamodb";
import type { DynamoDBDocumentClient } from "@aws-sdk/lib-dynamodb";
import { DynamoInventory } from "../../../src/infrastructure/dynamodb/inventory.js";

const tables = { stock: "stock", reservations: "reservations" };
const reservation = { orderId: "0193c5a0-0000-7000-8000-000000000001", sku: "mug", qty: 1 };

function cancelled(reasons?: CancellationReason[]) {
  return new TransactionCanceledException({
    message: "Transaction cancelled",
    $metadata: {},
    ...(reasons && { CancellationReasons: reasons }),
  });
}

function inventoryFailingWith(...errors: Error[]): DynamoInventory {
  const client = { send: () => Promise.reject(errors.shift() ?? new Error("unexpected call")) };
  return new DynamoInventory(client as unknown as DynamoDBDocumentClient, tables);
}

describe("DynamoInventory failure handling", () => {
  test("rethrows cancellations that are not a failed stock check, so the message is retried", async () => {
    const conflict = cancelled([{ Code: "None" }, { Code: "TransactionConflict" }]);
    await assert.rejects(inventoryFailingWith(conflict).reserve(reservation), (error) => error === conflict);

    const unexplained = cancelled();
    await assert.rejects(inventoryFailingWith(unexplained).reserve(reservation), (error) => error === unexplained);
  });

  test("reads back the outcome a concurrent delivery recorded while this one was rejecting the order", async () => {
    const outOfStock = () => cancelled([{ Code: "None" }, { Code: "ConditionalCheckFailed" }]);
    const recorded = (status: string) =>
      new ConditionalCheckFailedException({ message: "exists", $metadata: {}, Item: { status: { S: status } } });

    assert.equal(await inventoryFailingWith(outOfStock(), recorded("reserved")).reserve(reservation), "reserved");
    assert.equal(await inventoryFailingWith(outOfStock(), recorded("rejected")).reserve(reservation), "out_of_stock");
  });

  test("refuses to guess when the existing reservation has no recognised status", async () => {
    const inventory = inventoryFailingWith(cancelled([{ Code: "ConditionalCheckFailed" }, { Code: "None" }]));
    await assert.rejects(inventory.reserve(reservation), /no recognised status/);
  });

  test("rethrows when recording a rejection fails for any other reason", async () => {
    const inventory = inventoryFailingWith(
      cancelled([{ Code: "None" }, { Code: "ConditionalCheckFailed" }]),
      new Error("throttled"),
    );
    await assert.rejects(inventory.reserve(reservation), /throttled/);
  });
});
