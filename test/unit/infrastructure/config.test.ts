import assert from "node:assert/strict";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, test } from "node:test";
import {
  ConfigError,
  loadApiConfig,
  loadInventoryConfig,
  loadInventoryWorkerConfig,
  loadPruneConfig,
  loadRelayConfig,
  loadReservationConfig,
} from "../../../src/infrastructure/config.js";

const database = { DATABASE_URL: "postgresql://app:app@localhost:5432/orders" };
const databaseDefaults = {
  url: database.DATABASE_URL,
  poolMax: 10,
  tls: undefined,
  statementTimeoutMs: 10_000,
  idleInTransactionTimeoutMs: 20_000,
};
const brokers = { KAFKA_BROKERS: "localhost:9092" };
const auth = {
  AUTH_ISSUER: "https://identity.example.com/",
  AUTH_AUDIENCE: "order-api",
  AUTH_JWKS_URL: "https://identity.example.com/.well-known/jwks.json",
};

describe("configuration", () => {
  test("applies defaults and ignores blank values", () => {
    const config = loadApiConfig({ ...database, ...auth, PORT: " ", LOG_LEVEL: "" });
    assert.deepEqual(config, {
      environment: "development",
      logLevel: "info",
      port: 3001,
      database: databaseDefaults,
      telemetry: { otlpEndpoint: undefined },
      auth: { issuer: auth.AUTH_ISSUER, audience: auth.AUTH_AUDIENCE, jwksUrl: auth.AUTH_JWKS_URL },
    });
  });

  test("rejects a missing database url and an out of range port, naming both", () => {
    assert.throws(
      () => loadApiConfig({ ...auth, PORT: "70000" }),
      (error: unknown) =>
        error instanceof ConfigError && error.message.includes("DATABASE_URL") && error.message.includes("PORT"),
    );
    assert.throws(() => loadApiConfig({ ...auth, DATABASE_URL: "mysql://localhost/db" }), ConfigError);
    assert.throws(
      () => loadApiConfig({ ...database, ...auth, OTEL_EXPORTER_OTLP_ENDPOINT: "grpc://collector" }),
      ConfigError,
    );
  });

  test("refuses to start the API without an identity provider, or with plain HTTP keys in production", () => {
    assert.throws(() => loadApiConfig(database), /AUTH_ISSUER[\s\S]*AUTH_AUDIENCE[\s\S]*AUTH_JWKS_URL/);

    const local = { ...database, ...auth, AUTH_JWKS_URL: "http://localhost:8090/default/jwks" };
    assert.equal(loadApiConfig(local).auth.jwksUrl, local.AUTH_JWKS_URL);
    assert.throws(() => loadApiConfig({ ...local, NODE_ENV: "production" }), /must use https in production/);
  });

  test("parses a comma separated broker list for the relay", () => {
    const config = loadRelayConfig({
      ...database,
      KAFKA_BROKERS: " a:9092 , b:9092 ,",
      OUTBOX_BATCH_SIZE: "50",
      OTEL_EXPORTER_OTLP_ENDPOINT: "http://collector:4318",
    });
    assert.deepEqual(config.kafka, {
      brokers: ["a:9092", "b:9092"],
      clientId: "order-pipeline",
      credentials: undefined,
    });
    assert.deepEqual(config.outbox, {
      batchSize: 50,
      pollIntervalMs: 1000,
      maxRetryDelayMs: 60_000,
      publishTimeoutMs: 15_000,
      transactionTimeoutMs: 30_000,
    });
    assert.deepEqual(config.telemetry, { otlpEndpoint: "http://collector:4318" });
    assert.throws(() => loadRelayConfig({ ...database, KAFKA_BROKERS: "," }), /at least one broker/);
  });

  test("keeps published outbox rows for a week by default and caps the prune batch", () => {
    assert.deepEqual(loadPruneConfig(database).retention, { outboxDays: 7, batchSize: 1000 });
    assert.deepEqual(loadPruneConfig({ ...database, OUTBOX_RETENTION_DAYS: "2", PRUNE_BATCH_SIZE: "500" }).retention, {
      outboxDays: 2,
      batchSize: 500,
    });
    assert.throws(() => loadPruneConfig({ ...database, PRUNE_BATCH_SIZE: "100000" }), /PRUNE_BATCH_SIZE/);
  });

  test("needs no database to restock", () => {
    assert.deepEqual(loadInventoryConfig({ DYNAMODB_ENDPOINT: "http://localhost:8000" }), {
      environment: "development",
      logLevel: "info",
      inventory: { tables: { stock: "stock", reservations: "reservations" }, endpoint: "http://localhost:8000" },
    });
  });

  test("needs the database to reserve, because a reservation settles the order", () => {
    assert.deepEqual(loadReservationConfig({ ...database, RESERVATIONS_TABLE: "prod-reservations" }), {
      environment: "development",
      logLevel: "info",
      inventory: { tables: { stock: "stock", reservations: "prod-reservations" }, endpoint: undefined },
      database: databaseDefaults,
    });
    assert.throws(() => loadReservationConfig({}), /DATABASE_URL/);
  });

  test("combines inventory, database and kafka settings for the worker", () => {
    const config = loadInventoryWorkerConfig({ ...database, ...brokers, STOCK_TABLE: "prod-stock" });
    assert.deepEqual(config.kafka, {
      brokers: ["localhost:9092"],
      clientId: "order-pipeline",
      credentials: undefined,
      groupId: "inventory-reservation",
    });
    assert.equal(config.inventory.tables.stock, "prod-stock");
    assert.equal(config.database.url, database.DATABASE_URL);
    assert.throws(() => loadInventoryWorkerConfig({ ...database }), /KAFKA_BROKERS/);
    assert.throws(() => loadInventoryWorkerConfig({ KAFKA_BROKERS: "localhost:9092" }), /DATABASE_URL/);
  });

  test("takes Kafka credentials only as a pair", () => {
    const secured = { KAFKA_BROKERS: "b-1.kafka.internal:9096" };
    const config = loadInventoryWorkerConfig({
      ...database,
      ...secured,
      KAFKA_SASL_USERNAME: "worker",
      KAFKA_SASL_PASSWORD: "s3cret",
    });

    assert.deepEqual(config.kafka.credentials, { username: "worker", password: "s3cret" });
    assert.throws(
      () => loadRelayConfig({ ...database, ...secured, KAFKA_SASL_USERNAME: "relay" }),
      /KAFKA_SASL_PASSWORD[\s\S]*is required with KAFKA_SASL_USERNAME|is required with KAFKA_SASL_USERNAME[\s\S]*KAFKA_SASL_PASSWORD/,
    );
    assert.throws(
      () => loadInventoryWorkerConfig({ ...database, ...secured, KAFKA_SASL_PASSWORD: "s3cret" }),
      /is required with KAFKA_SASL_PASSWORD/,
    );
  });

  test("requires verified TLS to Postgres in production, trusting a CA bundle when one is given", () => {
    const verified = {
      DATABASE_URL: "postgresql://app:secret@db.internal:5432/orders?sslmode=verify-full&application_name=api",
    };
    const ca = join(mkdtempSync(join(tmpdir(), "ca-")), "bundle.pem");
    writeFileSync(ca, "-----BEGIN CERTIFICATE-----\n");

    const production = loadPruneConfig({ ...verified, NODE_ENV: "production", DATABASE_CA_FILE: ca }).database;
    assert.deepEqual(
      [production.url, production.tls],
      ["postgresql://app:secret@db.internal:5432/orders?application_name=api", { ca: "-----BEGIN CERTIFICATE-----\n" }],
    );
    assert.deepEqual(loadPruneConfig(verified).database.tls, { ca: undefined });

    for (const url of [database.DATABASE_URL, `${database.DATABASE_URL}?sslmode=disable`]) {
      assert.throws(
        () => loadReservationConfig({ DATABASE_URL: url, NODE_ENV: "production" }),
        /must set sslmode=verify-full in production/,
      );
    }
    assert.throws(
      () => loadInventoryWorkerConfig({ DATABASE_URL: `${database.DATABASE_URL}?sslmode=require`, ...brokers }),
      /sslmode must be verify-full or disable/,
    );
    assert.throws(() => loadApiConfig({ ...verified, ...auth, DATABASE_CA_FILE: "/missing/ca.pem" }), /cannot read/);
  });

  test("bounds statements and idle transactions, and keeps a relay publish inside both", () => {
    const relay = loadRelayConfig({
      ...database,
      ...brokers,
      DATABASE_STATEMENT_TIMEOUT_MS: "5000",
      DATABASE_IDLE_IN_TRANSACTION_TIMEOUT_MS: "25000",
      OUTBOX_PUBLISH_TIMEOUT_MS: "20000",
    });
    assert.deepEqual(
      [relay.database.statementTimeoutMs, relay.database.idleInTransactionTimeoutMs, relay.outbox.publishTimeoutMs],
      [5_000, 25_000, 20_000],
    );

    assert.throws(
      () => loadRelayConfig({ ...database, ...brokers, OUTBOX_PUBLISH_TIMEOUT_MS: "30000" }),
      (error: unknown) =>
        error instanceof ConfigError &&
        error.message.includes("must be longer than OUTBOX_PUBLISH_TIMEOUT_MS") &&
        error.message.includes("OUTBOX_TRANSACTION_TIMEOUT_MS") &&
        error.message.includes("DATABASE_IDLE_IN_TRANSACTION_TIMEOUT_MS"),
    );
  });
});
