import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { InvalidOrderError, parseNewOrder } from "../../../src/domain/order.js";

describe("parseNewOrder", () => {
  test("takes the customer from the caller, trims text fields and keeps only the known ones", () => {
    assert.deepEqual(parseNewOrder("customer-1", { customerId: "someone-else", sku: " mug ", qty: 2, price: 0 }), {
      customerId: "customer-1",
      sku: "mug",
      qty: 2,
    });
  });

  test("reports every invalid field with its path", () => {
    assert.throws(
      () => parseNewOrder("customer-1", { sku: "x".repeat(81), qty: 0 }),
      (error: unknown) =>
        error instanceof InvalidOrderError &&
        error.issues.map((issue) => issue.path.join(".")).join(",") === "sku,qty" &&
        error.message.startsWith("sku: "),
    );
  });

  test("rejects quantities that are fractional or outside a 32-bit integer", () => {
    for (const qty of [1.5, 2 ** 31, "1"]) {
      assert.throws(() => parseNewOrder("customer-1", { sku: "mug", qty }), InvalidOrderError, String(qty));
    }
  });

  test("rejects a body that is not an object", () => {
    assert.throws(
      () => parseNewOrder("customer-1", undefined),
      (error: unknown) => error instanceof InvalidOrderError && error.message.startsWith("order: "),
    );
  });
});
