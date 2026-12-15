import assert from "node:assert/strict";
import { after, beforeEach, describe, test } from "node:test";
import { context, propagation, ROOT_CONTEXT } from "@opentelemetry/api";
import { relayBatch } from "../../src/application/relay-outbox.js";
import { KafkaEventPublisher, type OutboundMessage, type Producer } from "../../src/infrastructure/kafka/kafka.js";
import { PrismaOrderRepository } from "../../src/infrastructure/prisma/order-repository.js";
import { PrismaOutbox } from "../../src/infrastructure/prisma/outbox.js";
import { readOrderEvent } from "../../src/interfaces/messaging/order-events.js";
import { assertDocumentedMessage, examplesOf, messageNames } from "../support/contracts.js";
import { createTestDatabase, resetDatabase } from "../support/database.js";
import { upstream } from "../support/tracing.js";

const db = createTestDatabase();
const orders = new PrismaOrderRepository(db);

beforeEach(() => resetDatabase(db));
after(() => db.$disconnect());

const typeOf = ({ value }: { value: string }) => (JSON.parse(value) as { type: string }).type;

async function placeOrder(key: string): Promise<string> {
  const result = await orders.place({ customerId: "customer-1", sku: "mug", qty: 1 }, { key, fingerprint: key });
  if (result.status !== "created") assert.fail(`order ${key} was ${result.status}`);
  return result.order.id;
}

describe("contracts/asyncapi.yaml", () => {
  test("every event the outbox relay sends is documented, and it sends every documented one", async () => {
    await context.with(propagation.extract(ROOT_CONTEXT, upstream), async () => {
      await placeOrder("pending");
      await orders.settle(await placeOrder("confirmed"), { status: "confirmed" });
      await orders.settle(await placeOrder("rejected"), { status: "rejected", reason: "out_of_stock" });
    });
    const sent: OutboundMessage[] = [];
    const producer: Pick<Producer, "send"> = {
      send: ({ messages }) => {
        sent.push(...(messages as OutboundMessage[]));
        return Promise.resolve([]);
      },
    };
    const publisher = new KafkaEventPublisher(producer, { topic: "orders.events", source: "/order-pipeline" });

    await relayBatch(new PrismaOutbox(db), publisher, 10);

    assert.equal(sent.length, 5);
    for (const message of sent) assertDocumentedMessage(message);
    assert.deepEqual(new Set(sent.map(typeOf)), new Set(messageNames("publishOrderEvents")));
  });

  test("documents a valid example of every event, and the inventory worker reads the ones it receives", () => {
    const examples = examplesOf("publishOrderEvents");
    for (const example of examples) assertDocumentedMessage(example);
    assert.deepEqual(new Set(examples.map(typeOf)), new Set(messageNames("publishOrderEvents")));
    for (const example of examplesOf("reserveStock")) assert.equal(readOrderEvent(example.value).kind, "order.placed");
  });
});
