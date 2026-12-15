import { PrismaPg } from "@prisma/adapter-pg";
import type { PoolConfig } from "pg";
import type { DatabaseConfig } from "../config.js";
import { Prisma, PrismaClient } from "./generated/client.js";

export { PrismaClient };

export function createPrismaClient(config: DatabaseConfig): PrismaClient {
  return new PrismaClient({ adapter: new PrismaPg(poolConfig(config)) });
}

/** Postgres ends statements and abandoned transactions itself, so a stuck client cannot hold locks indefinitely. */
export function poolConfig({ url, poolMax, tls, statementTimeoutMs, idleInTransactionTimeoutMs }: DatabaseConfig) {
  return {
    connectionString: url,
    max: poolMax,
    connectionTimeoutMillis: 5_000,
    statement_timeout: statementTimeoutMs,
    idle_in_transaction_session_timeout: idleInTransactionTimeoutMs,
    ...(tls && { ssl: { rejectUnauthorized: true, ...(tls.ca && { ca: tls.ca }) } }),
  } satisfies PoolConfig;
}

export function isUniqueViolation(error: unknown): boolean {
  return error instanceof Prisma.PrismaClientKnownRequestError && error.code === "P2002";
}
