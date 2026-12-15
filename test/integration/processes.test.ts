import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:net";
import { createInterface } from "node:readline";
import { after, beforeEach, describe, test } from "node:test";
import { PrismaOrderRepository } from "../../src/infrastructure/prisma/order-repository.js";
import { createTestDatabase, resetDatabase } from "../support/database.js";
import { createTestTables } from "../support/dynamodb.js";

type Line = { msg?: string } & Record<string, unknown>;

type Process = {
  child: ChildProcess;
  stdout: () => string;
  stderr: () => string;
  /** Resolves with the first JSON log line that matches. */
  waitForLog: (msg: string, timeoutMs?: number) => Promise<Line>;
  exited: Promise<number | null>;
};

const db = createTestDatabase();
// Never fetched: the API loads signing keys on the first token, and these tests send none.
const identity = {
  AUTH_ISSUER: "https://identity.test/",
  AUTH_AUDIENCE: "order-api",
  AUTH_JWKS_URL: "https://identity.test/jwks",
};

beforeEach(() => resetDatabase(db));
after(() => db.$disconnect());

// Runs an entry point the way its image does, as its own Node process, so startup, signals and exit codes are real.
function start(entry: string, env: Record<string, string> = {}, args: string[] = []): Process {
  // Under the test runner this variable would make the child report as a test file.
  const inherited = { ...process.env };
  delete inherited.NODE_TEST_CONTEXT;
  const child = spawn(process.execPath, ["--import", "tsx", `src/bin/${entry}.ts`, ...args], {
    env: { ...inherited, LOG_LEVEL: "info", ...env },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  let errors = "";
  const waiting: { msg: string; resolve: (line: Line) => void }[] = [];
  createInterface({ input: child.stdout }).on("line", (raw) => {
    output += `${raw}\n`;
    let line: Line;
    try {
      line = JSON.parse(raw) as Line;
    } catch {
      return;
    }
    for (const waiter of waiting.filter(({ msg }) => msg === line.msg)) waiter.resolve(line);
  });
  child.stderr.setEncoding("utf8").on("data", (chunk: string) => (errors += chunk));
  const exited = once(child, "exit").then(([code]) => code as number | null);

  return {
    child,
    stdout: () => output,
    stderr: () => errors,
    exited,
    waitForLog: (msg, timeoutMs = 30_000) =>
      new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          child.kill("SIGKILL");
          reject(new Error(`${entry} did not log "${msg}" within ${timeoutMs}ms:\n${output}`));
        }, timeoutMs);
        waiting.push({
          msg,
          resolve: (line) => {
            clearTimeout(timer);
            resolve(line);
          },
        });
      }),
  };
}

async function stopsCleanly(running: Process): Promise<void> {
  running.child.kill("SIGTERM");
  assert.equal(await running.exited, 0, running.stdout());
  assert.match(running.stdout(), /"msg":"shutting down"/);
}

async function freePort(): Promise<number> {
  const server = createServer().listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  server.close();
  assert.ok(address && typeof address === "object");
  return address.port;
}

describe("entry points", () => {
  test("the API serves its health checks and drains on SIGTERM", async () => {
    const port = await freePort();
    const api = start("api", { ...identity, PORT: String(port) });
    await api.waitForLog("listening");

    for (const path of ["/health/live", "/health/ready"]) {
      assert.equal((await fetch(`http://127.0.0.1:${port}${path}`)).status, 200, path);
    }
    await stopsCleanly(api);
  });

  test("the outbox relay publishes a placed order's event and stops on SIGTERM", async () => {
    const relay = start("outbox-relay", { OUTBOX_POLL_INTERVAL_MS: "100" });
    await relay.waitForLog("outbox relay started");

    await new PrismaOrderRepository(db).place(
      { customerId: "customer-1", sku: "mug", qty: 1 },
      { key: randomUUID(), fingerprint: "f" },
    );
    const published = await relay.waitForLog("published outbox batch");

    assert.equal(published.count, 1);
    await stopsCleanly(relay);
  });

  test("the inventory worker joins its consumer group and stops on SIGTERM", async () => {
    const worker = start("inventory-worker", { KAFKA_GROUP_ID: `process-test-${randomUUID()}` });
    await worker.waitForLog("inventory worker started");
    await stopsCleanly(worker);
  });

  test("prune runs once and exits 0", async () => {
    const prune = start("prune");
    const done = await prune.waitForLog("pruned expired records");

    assert.equal(done.outbox, 0);
    assert.equal(await prune.exited, 0);
  });

  test("restock prints the new stock level, and exits 2 with its usage when the arguments are wrong", async () => {
    const fixture = await createTestTables();
    const env = { STOCK_TABLE: fixture.tables.stock, RESERVATIONS_TABLE: fixture.tables.reservations };
    const sku = `sku-${randomUUID()}`;
    try {
      const restock = start("restock", env, ["--sku", sku, "--qty", "4"]);
      assert.equal(await restock.exited, 0, restock.stderr());
      assert.deepEqual(JSON.parse(restock.stdout()), { sku, available: 4 });

      const wrong = start("restock", env, ["--sku", sku]);
      assert.equal(await wrong.exited, 2);
      assert.match(wrong.stderr(), /usage: npm run inventory:restock/);
    } finally {
      await fixture.drop();
    }
  });

  test("a process with an invalid environment exits 1 and names the problem", async () => {
    const api = start("api", { ...identity, AUTH_JWKS_URL: "not a url" });
    assert.equal(await api.exited, 1);
    assert.match(api.stderr(), /AUTH_JWKS_URL/);
  });
});
