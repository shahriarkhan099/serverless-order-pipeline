import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, before, beforeEach, describe, test } from "node:test";
import type { EventPublisher, OutboxEvent, RelayedBatch } from "../../src/application/ports.js";
import { relayBatch } from "../../src/application/relay-outbox.js";
import { createKafka, createProducer, KafkaEventPublisher, kafkaTopics } from "../../src/infrastructure/kafka/kafka.js";
import { PrismaOutbox } from "../../src/infrastructure/prisma/outbox.js";
import { createTestDatabase, requireEnv, resetDatabase } from "../support/database.js";
import { silentLogger } from "../support/logger.js";
import { upstream } from "../support/tracing.js";

const db = createTestDatabase();
const outbox = new PrismaOutbox(db);
const producer = createProducer(
  createKafka(
    { brokers: requireEnv("KAFKA_BROKERS").split(","), clientId: "integration-test", credentials: undefined },
    silentLogger,
  ),
  15_000,
);

before(() => producer.connect());
beforeEach(() => resetDatabase(db));
after(async () => {
  await producer.disconnect();
  await db.$disconnect();
});

async function write(aggregateId: string, payload: object = {}, id: string = randomUUID()): Promise<string> {
  await db.outbox.create({ data: { id, aggregateId, type: "order.placed", payload } });
  return id;
}

const publishAll = (events: OutboxEvent[]): Promise<RelayedBatch> => Promise.resolve({ published: events, parked: [] });

class CollectingPublisher implements EventPublisher {
  readonly published: string[] = [];

  constructor(private readonly delayMs = 0) {}

  async publish(events: readonly OutboxEvent[]): Promise<void> {
    await new Promise((resolve) => setTimeout(resolve, this.delayMs));
    this.published.push(...events.map((event) => event.id));
  }
}

describe("PrismaOutbox", () => {
  test("claims pending events in the order the database numbered them, whatever their ids", async () => {
    const aggregateId = randomUUID();
    const later = await write(aggregateId, { step: 1 }, "ffffffff-ffff-7fff-bfff-ffffffffffff");
    const earlier = await write(aggregateId, { step: 2 }, "00000000-0000-7000-8000-000000000000");
    await db.outbox.updateMany({
      where: { id: later },
      data: { traceparent: upstream.traceparent, tracestate: "a=b" },
    });
    const [stored] = await db.outbox.findMany({ where: { id: later } });

    let claimed: OutboxEvent[] = [];
    await outbox.claim(10, (events) => {
      claimed = events;
      return publishAll(events);
    });

    assert.deepEqual(
      claimed.map((event) => event.id),
      [later, earlier],
    );
    assert.deepEqual(claimed[0], {
      id: later,
      aggregateId,
      type: "order.placed",
      payload: { step: 1 },
      occurredAt: stored?.createdAt,
      traceparent: upstream.traceparent,
      tracestate: "a=b",
      blocked: false,
    });
  });

  test("marks published and parked events in the claim's transaction and leaves the rest pending", async () => {
    const [published, parked, untouched] = await Promise.all([1, 2, 3].map(() => write(randomUUID())));

    await outbox.claim(10, (events) => {
      const byId = (id: string | undefined) => events.find((event) => event.id === id) ?? assert.fail("not claimed");
      return Promise.resolve({
        published: [byId(published)],
        parked: [{ event: byId(parked), reason: "x".repeat(5_000) }],
      });
    });

    const rows = await db.outbox.findMany();
    const row = (id: string | undefined) => rows.find((candidate) => candidate.id === id);
    assert.ok(row(published)?.publishedAt);
    assert.deepEqual([row(parked)?.publishedAt, row(parked)?.parkedAt instanceof Date], [null, true]);
    assert.equal(row(parked)?.lastError?.length, 2_000);
    assert.deepEqual([row(untouched)?.publishedAt, row(untouched)?.parkedAt], [null, null]);
  });

  test("flags the events of an aggregate that already has a parked event", async () => {
    const stuck = randomUUID();
    const parked = await write(stuck);
    await db.outbox.update({ where: { id: parked }, data: { parkedAt: new Date(), lastError: "too large" } });
    const follower = await write(stuck);
    const other = await write(randomUUID());

    const result = await outbox.claim(10, (events) =>
      Promise.resolve({ published: events.filter((event) => !event.blocked), parked: [] }),
    );

    assert.deepEqual(
      result.published.map((event) => event.id),
      [other],
    );
    assert.equal((await db.outbox.findUnique({ where: { id: follower } }))?.publishedAt, null);
  });

  test("changes nothing when the relay fails", async () => {
    await write(randomUUID());

    await assert.rejects(
      outbox.claim(10, () => Promise.reject(new Error("broker down"))),
      /broker down/,
    );

    assert.equal(await db.outbox.count({ where: { publishedAt: null, parkedAt: null } }), 1);
  });

  test("concurrent claims never hand out the same event", async () => {
    await Promise.all([1, 2, 3, 4, 5, 6].map(() => write(randomUUID())));
    const publisher = new CollectingPublisher(50);

    const batches = await Promise.all([1, 2, 3].map(() => relayBatch(outbox, publisher, 2)));

    assert.equal(
      batches.reduce((sum, batch) => sum + batch.published.length, 0),
      6,
    );
    assert.equal(new Set(publisher.published).size, 6);
  });

  test("claims nothing once drained, without calling the relay", async () => {
    const result = await outbox.claim(10, () => assert.fail("nothing to relay"));
    assert.deepEqual(result, { published: [], parked: [] });
  });

  test("reports how old the oldest pending event is and how many are parked", async () => {
    assert.deepEqual(await outbox.backlog(), { oldestPendingSeconds: 0, parked: 0 });

    await db.outbox.create({
      data: { aggregateId: randomUUID(), type: "order.placed", payload: {}, createdAt: new Date(Date.now() - 60_000) },
    });
    await db.outbox.create({
      data: { aggregateId: randomUUID(), type: "order.placed", payload: {}, parkedAt: new Date(), lastError: "x" },
    });
    await write(randomUUID());

    const { oldestPendingSeconds, parked } = await outbox.backlog();
    assert.ok(Math.abs(oldestPendingSeconds - 60) < 10, String(oldestPendingSeconds));
    assert.equal(parked, 1);
  });
});

describe("relaying to Kafka", () => {
  test("parks an event the broker refuses and the events behind it of the same order, and publishes the rest", async () => {
    const [first, refused, follower, other] = [randomUUID(), randomUUID(), randomUUID(), randomUUID()];
    const sent: string[] = [];
    const kafka = new KafkaEventPublisher(producer, { topic: kafkaTopics.orders, source: "/order-pipeline" });
    const publisher: EventPublisher = {
      publish: async (events) => {
        await kafka.publish(events);
        sent.push(...events.map((event) => event.id));
      },
    };
    const orderA = randomUUID();
    const orderB = randomUUID();
    await write(orderA, {}, first);
    await write(orderB, { blob: "x".repeat(1_100_000) }, refused);
    await write(orderB, {}, follower);
    await write(randomUUID(), {}, other);

    const result = await relayBatch(outbox, publisher, 10);

    assert.deepEqual(
      result.published.map((event) => event.id),
      [first, other],
    );
    assert.deepEqual(
      result.parked.map(({ event }) => event.id),
      [refused, follower],
    );
    const stored = await db.outbox.findUnique({ where: { id: refused } });
    assert.match(stored?.lastError ?? "", /too large/i);

    // The runbook: fix the cause, then requeue every parked event of the order at once.
    await db.outbox.update({ where: { id: refused }, data: { payload: {} } });
    await db.$executeRaw`UPDATE "outbox" SET "parked_at" = NULL, "last_error" = NULL
      WHERE "aggregate_id" = ${orderB}::uuid AND "parked_at" IS NOT NULL`;
    sent.length = 0;

    const requeued = await relayBatch(outbox, publisher, 10);

    assert.deepEqual(sent, [refused, follower]);
    assert.equal(requeued.parked.length, 0);
    assert.equal(await db.outbox.count({ where: { publishedAt: null } }), 0);
  });
});
