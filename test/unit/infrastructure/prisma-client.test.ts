import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { poolConfig } from "../../../src/infrastructure/prisma/client.js";

const database = {
  url: "postgresql://app:secret@db.internal:5432/orders",
  poolMax: 4,
  tls: undefined,
  statementTimeoutMs: 10_000,
  idleInTransactionTimeoutMs: 20_000,
};

describe("poolConfig", () => {
  test("passes the timeouts to every connection", () => {
    assert.deepEqual(poolConfig(database), {
      connectionString: database.url,
      max: 4,
      connectionTimeoutMillis: 5_000,
      statement_timeout: 10_000,
      idle_in_transaction_session_timeout: 20_000,
    });
  });

  test("verifies the server certificate, against the configured CA bundle when there is one", () => {
    assert.deepEqual(poolConfig({ ...database, tls: { ca: undefined } }).ssl, { rejectUnauthorized: true });
    assert.deepEqual(poolConfig({ ...database, tls: { ca: "PEM" } }).ssl, { rejectUnauthorized: true, ca: "PEM" });
  });
});
