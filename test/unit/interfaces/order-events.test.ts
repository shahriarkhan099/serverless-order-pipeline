import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { readOrderEvent } from "../../../src/interfaces/messaging/order-events.js";
import { anOrderPlaced } from "../../support/fixtures.js";

describe("readOrderEvent", () => {
  test("reads an order.placed CloudEvent", () => {
    const event = anOrderPlaced();
    assert.deepEqual(readOrderEvent(JSON.stringify(event)), { kind: "order.placed", event });
  });

  test("keeps the trace context of the producer", () => {
    const traced = { ...anOrderPlaced(), traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" };
    assert.deepEqual(readOrderEvent(JSON.stringify(traced)), { kind: "order.placed", event: traced });
  });

  test("accepts events from other producers that omit optional attributes", () => {
    const minimal: Record<string, unknown> = { ...anOrderPlaced() };
    delete minimal.subject;
    delete minimal.time;
    assert.equal(readOrderEvent(JSON.stringify(minimal)).kind, "order.placed");
  });

  test("ignores settlements and other event types on the stream", () => {
    for (const type of ["order.confirmed", "order.rejected", "order.cancelled"]) {
      assert.deepEqual(readOrderEvent(JSON.stringify({ type })), { kind: "ignored", type });
    }
  });

  test("reports why a message cannot be used", () => {
    const cases: [string, RegExp][] = [
      ["{", /not valid JSON/],
      ["null", /type is missing/],
      ['{"type":7}', /type is missing/],
      [JSON.stringify({ ...anOrderPlaced(), specversion: "0.3" }), /specversion/],
      [JSON.stringify(anOrderPlaced({ orderId: "ord-1" })), /orderId/],
      [JSON.stringify(anOrderPlaced({ qty: 0 })), /qty/],
    ];
    for (const [raw, reason] of cases) {
      const result = readOrderEvent(raw);
      assert.ok(result.kind === "malformed", raw);
      assert.match(result.reason, reason);
    }
  });
});
