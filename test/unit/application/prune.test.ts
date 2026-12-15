import assert from "node:assert/strict";
import { describe, test } from "node:test";
import type { ExpiringRecords } from "../../../src/application/ports.js";
import { pruneExpired } from "../../../src/application/prune.js";

class ExpiringRows implements ExpiringRecords {
  readonly calls: { cutoff: Date; limit: number }[] = [];

  constructor(private remaining: number) {}

  deleteBatch(cutoff: Date, limit: number): Promise<number> {
    this.calls.push({ cutoff, limit });
    const deleted = Math.min(limit, this.remaining);
    this.remaining -= deleted;
    return Promise.resolve(deleted);
  }
}

describe("pruneExpired", () => {
  test("deletes batch by batch until a batch comes back short", async () => {
    const rows = new ExpiringRows(25);
    const cutoff = new Date("2026-12-01T00:00:00Z");

    assert.equal(await pruneExpired(rows, cutoff, 10), 25);
    assert.deepEqual(
      rows.calls.map(({ limit }) => limit),
      [10, 10, 10],
    );
    assert.ok(rows.calls.every((call) => call.cutoff === cutoff));
  });

  test("checks once more after a full last batch", async () => {
    const rows = new ExpiringRows(20);

    assert.equal(await pruneExpired(rows, new Date(), 10), 20);
    assert.equal(rows.calls.length, 3);
  });

  test("asks once when nothing has expired", async () => {
    const rows = new ExpiringRows(0);

    assert.equal(await pruneExpired(rows, new Date(), 10), 0);
    assert.equal(rows.calls.length, 1);
  });
});
