import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, before, describe, test } from "node:test";
import { SpanKind } from "@opentelemetry/api";
import { orderService } from "../../src/application/orders.js";
import { relayOutbox } from "../../src/application/relay-outbox.js";
import { stockReservation } from "../../src/application/reserve-stock.js";
import { createDocumentClient, DynamoInventory } from "../../src/infrastructure/dynamodb/inventory.js";
import { createKafka, createProducer, KafkaEventPublisher, kafkaTopics } from "../../src/infrastructure/kafka/kafka.js";
import { PrismaOrderRepository } from "../../src/infrastructure/prisma/order-repository.js";
import { PrismaOutbox } from "../../src/infrastructure/prisma/outbox.js";
import { createApp } from "../../src/interfaces/http/app.js";
import { createInventoryConsumer, startInventoryConsumer } from "../../src/interfaces/kafka/inventory-consumer.js";
import { bearer, createTestIdentity } from "../support/auth.js";
import { createTestDatabase, requireEnv, resetDatabase } from "../support/database.js";
import { createTestTables, type TestTables } from "../support/dynamodb.js";
import { RecordingMetrics } from "../support/fakes.js";
import { listen, postJson, type TestServer } from "../support/http.js";
import { silentLogger } from "../support/logger.js";
import { finishedSpans, upstream } from "../support/tracing.js";

const db = createTestDatabase();
const orders = new PrismaOrderRepository(db);
const metrics = new RecordingMetrics();
const kafka = createKafka(
  { brokers: requireEnv("KAFKA_BROKERS").split(","), clientId: "order-flow-test", credentials: undefined },
  silentLogger,
);
const producer = createProducer(kafka, 15_000);
const consumer = createInventoryConsumer(kafka, `order-flow-${randomUUID()}`);
const stopRelay = new AbortController();
let relaying: Promise<void>;
let tables: TestTables;
let inventory: DynamoInventory;
let server: TestServer;
let customer: Record<string, string>;

before(async () => {
  await resetDatabase(db);
  tables = await createTestTables();
  inventory = new DynamoInventory(createDocumentClient(tables.endpoint), tables.tables);
  const identity = await createTestIdentity();
  customer = bearer(await identity.tokenFor("customer-1"));
  server = await listen(
    createApp({
      orders: orderService(orders),
      verifyToken: identity.verifyToken,
      readiness: () => Promise.resolve(),
      metrics,
      logger: silentLogger,
    }),
  );

  await producer.connect();
  relaying = relayOutbox(
    new PrismaOutbox(db),
    new KafkaEventPublisher(producer, { topic: kafkaTopics.orders, source: "/order-pipeline" }),
    { batchSize: 100, idleDelayMs: 50, maxRetryDelayMs: 1_000, signal: stopRelay.signal, metrics, log: silentLogger },
  );
  await startInventoryConsumer(consumer, {
    topic: kafkaTopics.orders,
    reserve: stockReservation(orders, inventory, metrics),
    logger: silentLogger,
  });
});
after(async () => {
  stopRelay.abort();
  await relaying;
  await consumer.disconnect();
  await producer.disconnect();
  await server.close();
  await tables.drop();
  await db.$disconnect();
});

async function settled(id: string, timeoutMs = 30_000): Promise<Record<string, unknown>> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const order = (await (await fetch(`${server.url}/orders/${id}`, { headers: customer })).json()) as Record<
      string,
      unknown
    >;
    if (order.status !== "pending") return order;
    if (Date.now() > deadline) assert.fail(`order ${id} still pending after ${timeoutMs}ms`);
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
}

describe("an order from request to settlement", () => {
  test("is placed over HTTP, relayed through Kafka, reserved in DynamoDB and confirmed, in one trace", async () => {
    const sku = `sku-${randomUUID()}`;
    await inventory.restock(sku, 5);
    finishedSpans.reset();

    const placed = await postJson(
      `${server.url}/orders`,
      { sku, qty: 2 },
      { ...customer, "idempotency-key": randomUUID(), traceparent: upstream.traceparent },
    );
    assert.equal(placed.status, 201);
    const id = String(placed.body.id);

    const order = await settled(id);

    assert.equal(order.status, "confirmed");
    assert.equal(await inventory.restock(sku, 0), 3);
    const events = await db.outbox.findMany({ where: { aggregateId: id }, orderBy: { seq: "asc" } });
    assert.deepEqual(
      events.map((event) => event.type),
      ["order.placed", "order.confirmed"],
    );

    const spans = finishedSpans.getFinishedSpans();
    const request = spans.find((span) => span.name === "POST /orders") ?? assert.fail("no request span");
    const reservation =
      spans.find(
        (span) => span.kind === SpanKind.CONSUMER && span.parentSpanContext?.spanId === request.spanContext().spanId,
      ) ?? assert.fail("the reservation did not continue the request's trace");
    assert.equal(request.spanContext().traceId, upstream.traceId);
    assert.equal(reservation.spanContext().traceId, upstream.traceId);
    assert.ok(
      spans.some(
        (span) =>
          span.kind === SpanKind.PRODUCER &&
          span.links.some((link) => link.context.spanId === request.spanContext().spanId),
      ),
      "the relay's send is not linked to the request",
    );
    assert.equal(events[1]?.traceparent, `00-${upstream.traceId}-${reservation.spanContext().spanId}-01`);
  });
});
