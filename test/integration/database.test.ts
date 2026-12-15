import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { createPrismaClient } from "../../src/infrastructure/prisma/client.js";
import { requireEnv } from "../support/database.js";

function connect(statementTimeoutMs: number, idleInTransactionTimeoutMs: number) {
  const url = requireEnv("DATABASE_URL");
  return createPrismaClient({ url, poolMax: 1, tls: undefined, statementTimeoutMs, idleInTransactionTimeoutMs });
}

describe("Postgres connections", () => {
  test("carry the configured statement and idle-in-transaction timeouts", async () => {
    const db = connect(10_000, 20_000);
    try {
      const settings = await db.$queryRaw<{ statement: string; idle: string }[]>`
        SELECT current_setting('statement_timeout') AS "statement",
          current_setting('idle_in_transaction_session_timeout') AS "idle"`;
      assert.deepEqual(settings, [{ statement: "10s", idle: "20s" }]);
    } finally {
      await db.$disconnect();
    }
  });

  test("have a statement that runs too long cancelled by Postgres", async () => {
    const db = connect(200, 20_000);
    try {
      await assert.rejects(db.$executeRaw`SELECT pg_sleep(2)`, /statement timeout/);
    } finally {
      await db.$disconnect();
    }
  });
});
