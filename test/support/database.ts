import { createPrismaClient, type PrismaClient } from "../../src/infrastructure/prisma/client.js";

export function requireEnv(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`${name} must be set for integration tests (see README "Testing")`);
  return value;
}

/** Tests truncate tables, so they refuse any database whose name does not end in _test. */
export function createTestDatabase(): PrismaClient {
  const url = requireEnv("DATABASE_URL");
  if (!new URL(url).pathname.endsWith("_test")) {
    throw new Error("DATABASE_URL must point at a database whose name ends in _test");
  }
  return createPrismaClient({
    url,
    poolMax: 5,
    tls: undefined,
    statementTimeoutMs: 10_000,
    idleInTransactionTimeoutMs: 20_000,
  });
}

export async function resetDatabase(db: PrismaClient): Promise<void> {
  await db.$executeRaw`TRUNCATE "outbox", "orders"`;
}
