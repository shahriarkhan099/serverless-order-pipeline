import type { ExpiringRecords } from "../../application/ports.js";
import type { PrismaClient } from "./client.js";

/** Ages outbox rows by when they reached the broker. Unpublished rows are never deleted. */
export class PrismaPublishedOutbox implements ExpiringRecords {
  constructor(private readonly db: PrismaClient) {}

  deleteBatch(cutoff: Date, limit: number): Promise<number> {
    return this.db.$executeRaw`
      DELETE FROM "outbox"
      WHERE "id" IN (SELECT "id" FROM "outbox" WHERE "published_at" < ${cutoff} LIMIT ${limit})`;
  }
}
