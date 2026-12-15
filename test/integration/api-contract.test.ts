import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, before, beforeEach, describe, test } from "node:test";
import type { Express } from "express";
import { orderService } from "../../src/application/orders.js";
import { PrismaOrderRepository } from "../../src/infrastructure/prisma/order-repository.js";
import { createApp } from "../../src/interfaces/http/app.js";
import { bearer, createTestIdentity } from "../support/auth.js";
import { assertDocumentedResponse, openapi } from "../support/contracts.js";
import { createTestDatabase, resetDatabase } from "../support/database.js";
import { RecordingMetrics } from "../support/fakes.js";
import { listen, type TestServer } from "../support/http.js";
import { silentLogger } from "../support/logger.js";

const db = createTestDatabase();
let ready: () => Promise<void> = () => Promise.resolve();
let app: Express;
let server: TestServer;
let customer: Record<string, string>;

before(async () => {
  const identity = await createTestIdentity();
  customer = bearer(await identity.tokenFor("customer-1"));
  app = createApp({
    orders: orderService(new PrismaOrderRepository(db)),
    verifyToken: identity.verifyToken,
    readiness: () => ready(),
    metrics: new RecordingMetrics(),
    logger: silentLogger,
  });
  server = await listen(app);
});
beforeEach(async () => {
  ready = () => Promise.resolve();
  await resetDatabase(db);
});
after(async () => {
  await server.close();
  await db.$disconnect();
});

const mug = { sku: "mug", qty: 1 };

type RequestOptions = { method?: string; body?: unknown; headers?: Record<string, string> };

function send(path: string, { method = "GET", body, headers = {} }: RequestOptions = {}): Promise<Response> {
  return fetch(`${server.url}${path}`, {
    method,
    headers: body === undefined ? headers : { "content-type": "application/json", ...headers },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
}

const placeOrder = (body: unknown, key = "order-1001") =>
  send("/orders", { method: "POST", body, headers: { ...customer, "idempotency-key": key } });

async function placedOrderId(): Promise<string> {
  const response = await placeOrder(mug, randomUUID());
  return ((await response.json()) as { id: string }).id;
}

const scenarios: { operation: string; status: number; request: () => Promise<Response> }[] = [
  { operation: "POST /orders", status: 201, request: () => placeOrder(mug) },
  {
    operation: "POST /orders",
    status: 200,
    request: async () => {
      await placeOrder(mug);
      return placeOrder(mug);
    },
  },
  { operation: "POST /orders", status: 400, request: () => placeOrder({ sku: "", qty: 0 }) },
  { operation: "POST /orders", status: 401, request: () => send("/orders", { method: "POST", body: mug }) },
  { operation: "POST /orders", status: 413, request: () => placeOrder({ ...mug, sku: "s".repeat(20_000) }) },
  {
    operation: "POST /orders",
    status: 422,
    request: async () => {
      await placeOrder(mug);
      return placeOrder({ ...mug, qty: 2 });
    },
  },
  {
    operation: "GET /orders/{id}",
    status: 200,
    request: async () => send(`/orders/${await placedOrderId()}`, { headers: customer }),
  },
  { operation: "GET /orders/{id}", status: 401, request: () => send(`/orders/${randomUUID()}`) },
  { operation: "GET /orders/{id}", status: 404, request: () => send(`/orders/${randomUUID()}`, { headers: customer }) },
  { operation: "GET /health/live", status: 200, request: () => send("/health/live") },
  { operation: "GET /health/ready", status: 200, request: () => send("/health/ready") },
  {
    operation: "GET /health/ready",
    status: 503,
    request: () => {
      ready = () => Promise.reject(new Error("database unreachable"));
      return send("/health/ready");
    },
  },
];

describe("contracts/openapi.yaml", () => {
  for (const { operation, status, request } of scenarios) {
    test(`${operation} answers ${status} as documented`, async () => {
      const response = await request();

      assert.equal(response.status, status);
      await assertDocumentedResponse(operation, response);
    });
  }

  test("documents every route the app serves, and every response above", () => {
    const paths = openapi.paths as Record<string, Record<string, { responses: Record<string, unknown> }>>;
    const operations = Object.entries(paths).flatMap(([path, methods]) =>
      Object.entries(methods).map(([method, { responses }]) => ({
        operation: `${method.toUpperCase()} ${path}`,
        responses,
      })),
    );

    assert.deepEqual(
      operations.map(({ operation }) => operation.replaceAll(/\{(\w+)\}/g, ":$1")).sort(),
      routes(app).sort(),
    );
    assert.deepEqual(
      operations
        .flatMap(({ operation, responses }) =>
          Object.keys(responses)
            .filter((status) => status !== "default")
            .map((status) => `${operation} ${status}`),
        )
        .sort(),
      scenarios.map(({ operation, status }) => `${operation} ${String(status)}`).sort(),
    );
  });
});

type Layer = { route?: { path: string; methods: Record<string, boolean> }; handle: { stack?: Layer[] } };

/** Every method and path in Express's own route table. */
function routes(target: Express): string[] {
  const visit = (stack: Layer[]): string[] =>
    stack.flatMap(({ route, handle }) =>
      route
        ? Object.keys(route.methods).map((method) => `${method.toUpperCase()} ${route.path}`)
        : visit(handle.stack ?? []),
    );
  return visit((target.router as unknown as { stack: Layer[] }).stack);
}
