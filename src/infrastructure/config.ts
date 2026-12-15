import { readFileSync } from "node:fs";
import { z } from "zod";

export class ConfigError extends Error {
  override readonly name = "ConfigError";
}

const positiveInt = z.coerce.number().int().positive();

const brokerList = z
  .string()
  .transform((value) =>
    value
      .split(",")
      .map((broker) => broker.trim())
      .filter(Boolean),
  )
  .pipe(z.array(z.string()).min(1, "must list at least one broker"));

const runtimeShape = {
  NODE_ENV: z.enum(["development", "test", "production"]).default("development"),
  LOG_LEVEL: z.enum(["fatal", "error", "warn", "info", "debug", "trace", "silent"]).default("info"),
};

const pemFile = z.string().transform((path, ctx) => {
  try {
    return readFileSync(path, "utf8");
  } catch {
    ctx.addIssue({ code: "custom", message: `cannot read ${path}` });
    return z.NEVER;
  }
});

const databaseShape = {
  DATABASE_URL: z.url({ protocol: /^postgres(ql)?$/ }),
  DATABASE_POOL_MAX: positiveInt.max(100).default(10),
  DATABASE_CA_FILE: pemFile.optional(),
  DATABASE_STATEMENT_TIMEOUT_MS: positiveInt.default(10_000),
  DATABASE_IDLE_IN_TRANSACTION_TIMEOUT_MS: positiveInt.default(20_000),
};

type DatabaseEnv = z.infer<z.ZodObject<typeof databaseShape & Pick<typeof runtimeShape, "NODE_ENV">>>;

// node-postgres verifies the certificate for sslmode require and verify-ca as well, unlike libpq, so only the two
// values that mean the same to both are accepted.
function requireVerifiedTlsInProduction(env: DatabaseEnv, ctx: z.RefinementCtx) {
  const sslmode = new URL(env.DATABASE_URL).searchParams.get("sslmode");
  if (sslmode !== null && sslmode !== "disable" && sslmode !== "verify-full") {
    ctx.addIssue({ code: "custom", path: ["DATABASE_URL"], message: "sslmode must be verify-full or disable" });
  } else if (env.NODE_ENV === "production" && sslmode !== "verify-full") {
    ctx.addIssue({ code: "custom", path: ["DATABASE_URL"], message: "must set sslmode=verify-full in production" });
  }
}

const kafkaShape = {
  KAFKA_BROKERS: brokerList,
  KAFKA_CLIENT_ID: z.string().default("order-pipeline"),
  KAFKA_SASL_USERNAME: z.string().optional(),
  KAFKA_SASL_PASSWORD: z.string().optional(),
};

type KafkaEnv = z.infer<z.ZodObject<typeof kafkaShape>>;

function requireBothCredentials(env: KafkaEnv, ctx: z.RefinementCtx) {
  if (env.KAFKA_SASL_USERNAME && !env.KAFKA_SASL_PASSWORD) {
    ctx.addIssue({ code: "custom", path: ["KAFKA_SASL_PASSWORD"], message: "is required with KAFKA_SASL_USERNAME" });
  }
  if (env.KAFKA_SASL_PASSWORD && !env.KAFKA_SASL_USERNAME) {
    ctx.addIssue({ code: "custom", path: ["KAFKA_SASL_USERNAME"], message: "is required with KAFKA_SASL_PASSWORD" });
  }
}

const telemetryShape = {
  OTEL_EXPORTER_OTLP_ENDPOINT: z.url({ protocol: /^https?$/ }).optional(),
};

const authShape = {
  AUTH_ISSUER: z.url(),
  AUTH_AUDIENCE: z.string().min(1),
  AUTH_JWKS_URL: z.url({ protocol: /^https?$/ }),
};

type AuthEnv = z.infer<z.ZodObject<typeof authShape & Pick<typeof runtimeShape, "NODE_ENV">>>;

// Signing keys fetched over plain HTTP could be swapped in transit, and every token would then be forgeable.
function requireHttpsKeysInProduction(env: AuthEnv, ctx: z.RefinementCtx) {
  if (env.NODE_ENV === "production" && new URL(env.AUTH_JWKS_URL).protocol !== "https:") {
    ctx.addIssue({ code: "custom", path: ["AUTH_JWKS_URL"], message: "must use https in production" });
  }
}

const inventoryShape = {
  STOCK_TABLE: z.string().min(3).default("stock"),
  RESERVATIONS_TABLE: z.string().min(3).default("reservations"),
  DYNAMODB_ENDPOINT: z.url({ protocol: /^https?$/ }).optional(),
};

const apiSchema = z
  .object({
    ...runtimeShape,
    ...databaseShape,
    ...telemetryShape,
    ...authShape,
    PORT: z.coerce.number().int().min(1).max(65535).default(3001),
  })
  .superRefine(requireVerifiedTlsInProduction)
  .superRefine(requireHttpsKeysInProduction);

const relayShape = {
  ...runtimeShape,
  ...databaseShape,
  ...kafkaShape,
  ...telemetryShape,
  OUTBOX_BATCH_SIZE: positiveInt.max(1000).default(100),
  OUTBOX_POLL_INTERVAL_MS: positiveInt.default(1000),
  OUTBOX_MAX_RETRY_DELAY_MS: positiveInt.default(60_000),
  OUTBOX_PUBLISH_TIMEOUT_MS: positiveInt.default(15_000),
  OUTBOX_TRANSACTION_TIMEOUT_MS: positiveInt.default(30_000),
};

// A publish waits on the broker while the batch's transaction is open and idle, so both limits must outlast it.
function publishWithinTransaction(env: z.infer<z.ZodObject<typeof relayShape>>, ctx: z.RefinementCtx) {
  for (const limit of ["OUTBOX_TRANSACTION_TIMEOUT_MS", "DATABASE_IDLE_IN_TRANSACTION_TIMEOUT_MS"] as const) {
    if (env[limit] <= env.OUTBOX_PUBLISH_TIMEOUT_MS) {
      ctx.addIssue({ code: "custom", path: [limit], message: "must be longer than OUTBOX_PUBLISH_TIMEOUT_MS" });
    }
  }
}

const relaySchema = z
  .object(relayShape)
  .superRefine(requireVerifiedTlsInProduction)
  .superRefine(requireBothCredentials)
  .superRefine(publishWithinTransaction);

const pruneSchema = z
  .object({
    ...runtimeShape,
    ...databaseShape,
    OUTBOX_RETENTION_DAYS: positiveInt.default(7),
    PRUNE_BATCH_SIZE: positiveInt.max(10_000).default(1000),
  })
  .superRefine(requireVerifiedTlsInProduction);

const inventorySchema = z.object({ ...runtimeShape, ...inventoryShape });

const reservationSchema = z
  .object({ ...runtimeShape, ...inventoryShape, ...databaseShape })
  .superRefine(requireVerifiedTlsInProduction);

const inventoryWorkerSchema = z
  .object({
    ...runtimeShape,
    ...inventoryShape,
    ...databaseShape,
    ...kafkaShape,
    ...telemetryShape,
    KAFKA_GROUP_ID: z.string().default("inventory-reservation"),
  })
  .superRefine(requireVerifiedTlsInProduction)
  .superRefine(requireBothCredentials);

export type LogLevel = z.infer<typeof runtimeShape.LOG_LEVEL>;
export type DatabaseConfig = {
  /** Without sslmode, which `tls` carries instead. */
  url: string;
  poolMax: number;
  /** Verified TLS, against `ca` when set and Node's bundled public CAs otherwise. */
  tls: { ca: string | undefined } | undefined;
  statementTimeoutMs: number;
  idleInTransactionTimeoutMs: number;
};
export type KafkaConfig = {
  brokers: string[];
  clientId: string;
  /** SASL/SCRAM-SHA-512 over TLS when set, plaintext otherwise. */
  credentials: { username: string; password: string } | undefined;
};
export type TelemetryConfig = { otlpEndpoint: string | undefined };
export type AuthConfig = { issuer: string; audience: string; jwksUrl: string };
export type InventoryTables = { stock: string; reservations: string };

type RuntimeConfig = {
  environment: "development" | "test" | "production";
  logLevel: LogLevel;
};

export type ApiConfig = RuntimeConfig & {
  port: number;
  database: DatabaseConfig;
  telemetry: TelemetryConfig;
  auth: AuthConfig;
};

export type RelayConfig = RuntimeConfig & {
  database: DatabaseConfig;
  kafka: KafkaConfig;
  telemetry: TelemetryConfig;
  outbox: {
    batchSize: number;
    pollIntervalMs: number;
    maxRetryDelayMs: number;
    publishTimeoutMs: number;
    transactionTimeoutMs: number;
  };
};

export type PruneConfig = RuntimeConfig & {
  database: DatabaseConfig;
  retention: { outboxDays: number; batchSize: number };
};

export type InventoryConfig = RuntimeConfig & {
  inventory: { tables: InventoryTables; endpoint: string | undefined };
};

export type ReservationConfig = InventoryConfig & {
  database: DatabaseConfig;
};

export type InventoryWorkerConfig = ReservationConfig & {
  kafka: KafkaConfig & { groupId: string };
  telemetry: TelemetryConfig;
};

export function loadApiConfig(env: NodeJS.ProcessEnv = process.env): ApiConfig {
  const parsed = parse(apiSchema, env);
  return {
    ...toRuntime(parsed),
    port: parsed.PORT,
    database: toDatabase(parsed),
    telemetry: toTelemetry(parsed),
    auth: { issuer: parsed.AUTH_ISSUER, audience: parsed.AUTH_AUDIENCE, jwksUrl: parsed.AUTH_JWKS_URL },
  };
}

export function loadRelayConfig(env: NodeJS.ProcessEnv = process.env): RelayConfig {
  const parsed = parse(relaySchema, env);
  return {
    ...toRuntime(parsed),
    database: toDatabase(parsed),
    kafka: toKafka(parsed),
    telemetry: toTelemetry(parsed),
    outbox: {
      batchSize: parsed.OUTBOX_BATCH_SIZE,
      pollIntervalMs: parsed.OUTBOX_POLL_INTERVAL_MS,
      maxRetryDelayMs: parsed.OUTBOX_MAX_RETRY_DELAY_MS,
      publishTimeoutMs: parsed.OUTBOX_PUBLISH_TIMEOUT_MS,
      transactionTimeoutMs: parsed.OUTBOX_TRANSACTION_TIMEOUT_MS,
    },
  };
}

export function loadPruneConfig(env: NodeJS.ProcessEnv = process.env): PruneConfig {
  const parsed = parse(pruneSchema, env);
  return {
    ...toRuntime(parsed),
    database: toDatabase(parsed),
    retention: { outboxDays: parsed.OUTBOX_RETENTION_DAYS, batchSize: parsed.PRUNE_BATCH_SIZE },
  };
}

export function loadInventoryConfig(env: NodeJS.ProcessEnv = process.env): InventoryConfig {
  return toInventory(parse(inventorySchema, env));
}

export function loadReservationConfig(env: NodeJS.ProcessEnv = process.env): ReservationConfig {
  const parsed = parse(reservationSchema, env);
  return { ...toInventory(parsed), database: toDatabase(parsed) };
}

export function loadInventoryWorkerConfig(env: NodeJS.ProcessEnv = process.env): InventoryWorkerConfig {
  const parsed = parse(inventoryWorkerSchema, env);
  return {
    ...toInventory(parsed),
    database: toDatabase(parsed),
    kafka: { ...toKafka(parsed), groupId: parsed.KAFKA_GROUP_ID },
    telemetry: toTelemetry(parsed),
  };
}

function parse<T extends z.ZodType>(schema: T, env: NodeJS.ProcessEnv): z.infer<T> {
  const present = Object.fromEntries(Object.entries(env).filter(([, value]) => value?.trim()));
  const result = schema.safeParse(present);
  if (!result.success) throw new ConfigError(`Invalid environment\n${z.prettifyError(result.error)}`);
  return result.data;
}

function toRuntime(env: z.infer<z.ZodObject<typeof runtimeShape>>): RuntimeConfig {
  return { environment: env.NODE_ENV, logLevel: env.LOG_LEVEL };
}

function toDatabase(env: DatabaseEnv): DatabaseConfig {
  const url = new URL(env.DATABASE_URL);
  const verified = url.searchParams.get("sslmode") === "verify-full";
  // node-postgres lets TLS settings in the URL replace the ones it is given, so they travel separately.
  url.searchParams.delete("sslmode");
  return {
    url: url.toString(),
    poolMax: env.DATABASE_POOL_MAX,
    tls: verified ? { ca: env.DATABASE_CA_FILE } : undefined,
    statementTimeoutMs: env.DATABASE_STATEMENT_TIMEOUT_MS,
    idleInTransactionTimeoutMs: env.DATABASE_IDLE_IN_TRANSACTION_TIMEOUT_MS,
  };
}

function toKafka(env: KafkaEnv): KafkaConfig {
  const { KAFKA_SASL_USERNAME: username, KAFKA_SASL_PASSWORD: password } = env;
  return {
    brokers: env.KAFKA_BROKERS,
    clientId: env.KAFKA_CLIENT_ID,
    credentials: username && password ? { username, password } : undefined,
  };
}

function toTelemetry(env: z.infer<z.ZodObject<typeof telemetryShape>>): TelemetryConfig {
  return { otlpEndpoint: env.OTEL_EXPORTER_OTLP_ENDPOINT };
}

function toInventory(env: z.infer<typeof inventorySchema>): InventoryConfig {
  return {
    ...toRuntime(env),
    inventory: {
      tables: { stock: env.STOCK_TABLE, reservations: env.RESERVATIONS_TABLE },
      endpoint: env.DYNAMODB_ENDPOINT,
    },
  };
}
