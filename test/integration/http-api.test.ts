import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, before, beforeEach, describe, test } from "node:test";
import { SpanKind, SpanStatusCode } from "@opentelemetry/api";
import { orderService } from "../../src/application/orders.js";
import { createLogger } from "../../src/infrastructure/logger.js";
import { PrismaOrderRepository } from "../../src/infrastructure/prisma/order-repository.js";
import { createApp } from "../../src/interfaces/http/app.js";
import { bearer, createTestIdentity, type TestIdentity } from "../support/auth.js";
import { createTestDatabase, resetDatabase } from "../support/database.js";
import { RecordingMetrics } from "../support/fakes.js";
import { listen, postJson, type TestServer } from "../support/http.js";
import { recordingLogger, silentLogger } from "../support/logger.js";
import { finishedSpans, upstream } from "../support/tracing.js";

const db = createTestDatabase();
const metrics = new RecordingMetrics();
let ready: () => Promise<void> = () => Promise.resolve();
let identity: TestIdentity;
let server: TestServer;
let customer: Record<string, string>;

before(async () => {
  identity = await createTestIdentity();
  customer = bearer(await identity.tokenFor("customer-1"));
  server = await listen(
    createApp({
      orders: orderService(new PrismaOrderRepository(db)),
      verifyToken: identity.verifyToken,
      readiness: () => ready(),
      metrics,
      logger: silentLogger,
    }),
  );
});
beforeEach(async () => {
  ready = () => Promise.resolve();
  metrics.recorded.length = 0;
  finishedSpans.reset();
  await resetDatabase(db);
});
after(async () => {
  await server.close();
  await db.$disconnect();
});

const mug = { sku: "mug", qty: 1 };
const placeOrder = (body: unknown, key = "order-1001") =>
  postJson(`${server.url}/orders`, body, { ...customer, "idempotency-key": key });
const getOrder = (id: string, headers = customer) => fetch(`${server.url}/orders/${id}`, { headers });

describe("POST /orders", () => {
  test("creates a pending order for the caller with 201 and a Location header", async () => {
    const response = await placeOrder(mug);

    assert.equal(response.status, 201);
    assert.equal(response.headers.get("location"), `/orders/${String(response.body.id)}`);
    assert.equal(response.headers.get("idempotent-replayed"), null);
    assert.deepEqual(
      { ...response.body, id: typeof response.body.id, createdAt: typeof response.body.createdAt },
      { ...mug, customerId: "customer-1", id: "string", status: "pending", createdAt: "string" },
    );
  });

  test("replays the original order for a repeated key and refuses the key for a different order", async () => {
    const created = await placeOrder(mug);
    const replayed = await placeOrder(mug);
    const reused = await placeOrder({ ...mug, qty: 5 });

    assert.equal(replayed.status, 200);
    assert.equal(replayed.headers.get("idempotent-replayed"), "true");
    assert.deepEqual(replayed.body, created.body);
    assert.deepEqual(
      [reused.status, reused.body],
      [
        422,
        {
          type: "about:blank",
          title: "Unprocessable Entity",
          status: 422,
          detail: "This Idempotency-Key was already used for a different order.",
        },
      ],
    );
  });

  test("requires a well-formed Idempotency-Key header", async () => {
    const invalid = "must be 1 to 255 visible ASCII characters";
    const cases: [Record<string, string>, string][] = [
      [{}, "is required"],
      [{ "idempotency-key": "has space" }, invalid],
      [{ "idempotency-key": "k".repeat(256) }, invalid],
    ];
    for (const [headers, detail] of cases) {
      const response = await postJson(`${server.url}/orders`, mug, { ...customer, ...headers });
      assert.deepEqual([response.status, response.body.errors], [400, [{ detail, header: "Idempotency-Key" }]]);
    }
    assert.equal(await db.order.count(), 0);
  });

  test("points at each invalid field in the body", async () => {
    const response = await placeOrder({ sku: "", qty: 0 });

    assert.equal(response.status, 400);
    assert.equal(response.headers.get("content-type"), "application/problem+json; charset=utf-8");
    assert.equal(response.body.detail, "One or more fields are invalid.");
    assert.deepEqual(
      (response.body.errors as { pointer: string }[]).map((error) => error.pointer),
      ["#/sku", "#/qty"],
    );
    assert.equal(await db.order.count(), 0);
  });

  test("answers malformed and oversized bodies with a 4xx problem", async () => {
    const malformed = await placeOrder("{");
    assert.deepEqual([malformed.status, malformed.body.title], [400, "Bad Request"]);

    const oversized = await placeOrder({ ...mug, sku: "s".repeat(20_000) });
    assert.deepEqual([oversized.status, oversized.body.title], [413, "Payload Too Large"]);
  });
});

describe("GET /orders/:id", () => {
  test("returns the caller's order", async () => {
    const created = await placeOrder(mug);
    const response = await getOrder(String(created.body.id));
    assert.deepEqual([response.status, await response.json()], [200, created.body]);
  });

  test("shows how and when an order was settled", async () => {
    const created = await placeOrder(mug);
    const id = String(created.body.id);
    await new PrismaOrderRepository(db).settle(id, { status: "rejected", reason: "out_of_stock" });

    const body = (await (await getOrder(id)).json()) as Record<string, unknown>;

    assert.deepEqual([body.status, body.rejectionReason], ["rejected", "out_of_stock"]);
    assert.match(String(body.settledAt), /^\d{4}-\d{2}-\d{2}T/);
  });

  test("hides another customer's order, as well as unknown and malformed ids", async () => {
    const created = await placeOrder(mug);
    const stranger = bearer(await identity.tokenFor("customer-2"));

    for (const [id, headers] of [
      [String(created.body.id), stranger],
      [randomUUID(), customer],
      ["not-a-uuid", customer],
    ] as const) {
      const response = await getOrder(id, headers);
      assert.deepEqual(
        [response.status, await response.json()],
        [404, { type: "about:blank", title: "Not Found", status: 404 }],
        id,
      );
    }
  });
});

describe("authentication", () => {
  test("challenges a request without a bearer token", async () => {
    for (const headers of [{}, { authorization: "Basic Y3VzdG9tZXI6c2VjcmV0" }, { authorization: "Bearer" }]) {
      const response = await fetch(`${server.url}/orders/${randomUUID()}`, { headers });

      assert.equal(response.status, 401);
      assert.equal(response.headers.get("www-authenticate"), "Bearer");
      assert.deepEqual(await response.json(), {
        type: "about:blank",
        title: "Unauthorized",
        status: 401,
        detail: "A bearer token is required.",
      });
    }
  });

  test("rejects an invalid token and logs why, with the token itself redacted", async () => {
    const written: string[] = [];
    const logger = createLogger({ service: "order-api", level: "info" }, { write: (line) => void written.push(line) });
    const app = await listen(
      createApp({
        orders: orderService(new PrismaOrderRepository(db)),
        verifyToken: identity.verifyToken,
        readiness: () => Promise.resolve(),
        metrics,
        logger,
      }),
    );
    const expired = await identity.issue({ subject: "customer-1", expiresIn: "-1m" });
    try {
      const response = await fetch(`${app.url}/orders`, { method: "POST", headers: bearer(expired) });

      assert.equal(response.status, 401);
      assert.equal(response.headers.get("www-authenticate"), 'Bearer error="invalid_token"');
      assert.equal(
        ((await response.json()) as { detail: string }).detail,
        "The bearer token is invalid or has expired.",
      );
      const lines = written.map((line) => JSON.parse(line) as Record<string, unknown>);
      const rejected = lines.find((line) => line.msg === "rejected bearer token");
      assert.match(String(rejected?.reason), /"exp"/);
      const [span = assert.fail("no span")] = finishedSpans.getFinishedSpans();
      assert.deepEqual(
        [rejected?.trace_id, rejected?.span_id],
        [span.spanContext().traceId, span.spanContext().spanId],
      );
      assert.ok(written.some((line) => line.includes('"authorization":"[redacted]"')));
      assert.equal(written.join("").includes(expired), false);
    } finally {
      await app.close();
    }
  });

  test("leaves the health checks open", async () => {
    assert.equal((await fetch(`${server.url}/health/live`)).status, 200);
    assert.equal((await fetch(`${server.url}/health/ready`)).status, 200);
  });
});

describe("operational endpoints", () => {
  test("liveness is always ok and readiness reflects the database check", async () => {
    assert.equal((await fetch(`${server.url}/health/live`)).status, 200);
    assert.equal((await fetch(`${server.url}/health/ready`)).status, 200);

    ready = () => Promise.reject(new Error("database unreachable"));
    const unavailable = await fetch(`${server.url}/health/ready`);
    assert.deepEqual([unavailable.status, await unavailable.json()], [503, { status: "unavailable" }]);
  });

  test("echoes a safe request id and replaces an unsafe one", async () => {
    const echoed = await fetch(`${server.url}/nope`, { headers: { ...customer, "x-request-id": "req-42" } });
    assert.equal(echoed.headers.get("x-request-id"), "req-42");

    const replaced = await fetch(`${server.url}/nope`, {
      headers: { ...customer, "x-request-id": "bad id\twith tab" },
    });
    assert.match(replaced.headers.get("x-request-id") ?? "", /^[0-9a-f-]{36}$/);
  });

  test("records request durations by route pattern, never by raw path", async () => {
    const created = await placeOrder(mug);
    await getOrder(String(created.body.id));
    await placeOrder("{");
    await fetch(`${server.url}/nope`, { headers: customer });
    await fetch(`${server.url}/nope`);
    await fetch(`${server.url}/health/live`);

    assert.deepEqual(
      metrics.recorded.map(({ name, attributes }) => [
        name,
        attributes["http.request.method"],
        attributes["http.route"],
        attributes["http.response.status_code"],
      ]),
      [
        ["http.server.request.duration", "POST", "/orders", "201"],
        ["http.server.request.duration", "GET", "/orders/:id", "200"],
        ["http.server.request.duration", "POST", "/orders", "400"],
        ["http.server.request.duration", "GET", "unmatched", "404"],
        ["http.server.request.duration", "GET", "unmatched", "401"],
      ],
    );
    assert.ok(metrics.recorded.every(({ value }) => value > 0 && value < 5));
  });

  test("records a request the client abandons, once, without a status code", async () => {
    const reached = Promise.withResolvers<undefined>();
    const held = Promise.withResolvers<undefined>();
    const recorded = new RecordingMetrics();
    const slow = await listen(
      createApp({
        orders: {
          place: async () => {
            reached.resolve(undefined);
            await held.promise;
            throw new Error("the client is gone");
          },
          find: () => Promise.reject(new Error("unused")),
        },
        verifyToken: identity.verifyToken,
        readiness: () => Promise.resolve(),
        metrics: recorded,
        logger: silentLogger,
      }),
    );
    try {
      const abandon = new AbortController();
      const request = postJson(`${slow.url}/orders`, mug, { ...customer, "idempotency-key": "k" }, abandon.signal);
      await reached.promise;
      abandon.abort();
      await assert.rejects(request);
      for (let waited = 0; recorded.recorded.length === 0 && waited < 2_000; waited += 10) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      held.resolve(undefined);
      await new Promise((resolve) => setTimeout(resolve, 50));

      assert.deepEqual(
        recorded.recorded.map(({ attributes }) => attributes),
        [{ "http.request.method": "POST", "http.route": "/orders", "error.type": "aborted" }],
      );
      const span = finishedSpans.getFinishedSpans().find(({ name }) => name === "POST /orders");
      assert.deepEqual(
        [span?.attributes["error.type"], span?.attributes["http.response.status_code"]],
        ["aborted", undefined],
      );
    } finally {
      await slow.close();
    }
  });

  test("hides unexpected errors behind a 500 and logs them", async () => {
    const { logger, lines } = recordingLogger();
    const failing = await listen(
      createApp({
        orders: {
          place: () => Promise.reject(new Error("connection reset")),
          find: () => Promise.reject(new Error("unused")),
        },
        verifyToken: identity.verifyToken,
        readiness: () => Promise.resolve(),
        metrics,
        logger,
      }),
    );
    try {
      const response = await postJson(`${failing.url}/orders`, mug, { ...customer, "idempotency-key": "k" });
      assert.deepEqual(
        [response.status, response.body],
        [500, { type: "about:blank", title: "Internal Server Error", status: 500 }],
      );
      assert.ok(lines.some((line) => line.msg === "request failed"));
      assert.equal(finishedSpans.getFinishedSpans()[0]?.status.code, SpanStatusCode.ERROR);
    } finally {
      await failing.close();
    }
  });

  test("traces each request in a server span that continues the caller's trace", async () => {
    await postJson(`${server.url}/orders`, mug, {
      ...customer,
      "idempotency-key": "order-1001",
      traceparent: upstream.traceparent,
    });
    await fetch(`${server.url}/nope`, { headers: customer });
    await fetch(`${server.url}/health/live`);

    const [placed = assert.fail("no span"), unmatched, ...others] = finishedSpans.getFinishedSpans();
    assert.deepEqual(
      [placed.name, placed.kind, placed.spanContext().traceId, placed.parentSpanContext?.spanId],
      ["POST /orders", SpanKind.SERVER, upstream.traceId, upstream.spanId],
    );
    assert.deepEqual(placed.attributes, {
      "http.request.method": "POST",
      "url.path": "/orders",
      "http.route": "/orders",
      "http.response.status_code": 201,
    });
    assert.deepEqual([unmatched?.name, unmatched?.attributes["http.route"]], ["GET", undefined]);
    assert.equal(others.length, 0);
    const [event] = await db.outbox.findMany();
    assert.equal(event?.traceparent, `00-${upstream.traceId}-${placed.spanContext().spanId}-01`);
  });
});
