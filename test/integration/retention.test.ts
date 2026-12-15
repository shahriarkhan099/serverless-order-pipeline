import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, beforeEach, describe, test } from "node:test";
import { PrismaPublishedOutbox } from "../../src/infrastructure/prisma/retention.js";
import { createTestDatabase, resetDatabase } from "../support/database.js";

const db = createTestDatabase();
const daysAgo = (days: number) => new Date(Date.now() - days * 86_400_000);
const outboxRow = (label: string, publishedAt: Date | null) => ({
  aggregateId: randomUUID(),
  type: "order.placed",
  payload: { label },
  createdAt: daysAgo(60),
  publishedAt,
});

beforeEach(() => resetDatabase(db));
after(() => db.$disconnect());

describe("PrismaPublishedOutbox", () => {
  test("deletes rows published before the cutoff and never an unpublished one", async () => {
    await db.outbox.createMany({
      data: [outboxRow("expired", daysAgo(10)), outboxRow("recent", daysAgo(1)), outboxRow("unpublished", null)],
    });

    assert.equal(await new PrismaPublishedOutbox(db).deleteBatch(daysAgo(7), 10), 1);

    const left = await db.outbox.findMany({ orderBy: { seq: "asc" } });
    assert.deepEqual(
      left.map((row) => row.payload),
      [{ label: "recent" }, { label: "unpublished" }],
    );
  });

  test("deletes no more than the limit at a time", async () => {
    await db.outbox.createMany({ data: ["a", "b", "c", "d", "e"].map((id) => outboxRow(id, daysAgo(10))) });
    const outbox = new PrismaPublishedOutbox(db);

    assert.equal(await outbox.deleteBatch(daysAgo(7), 3), 3);
    assert.equal(await outbox.deleteBatch(daysAgo(7), 3), 2);
    assert.equal(await db.outbox.count(), 0);
  });
});
