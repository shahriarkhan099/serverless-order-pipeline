import type { ClaimedEvent, Outbox, OutboxBacklog, RelayedBatch } from "../../application/ports.js";
import type { PrismaClient } from "./client.js";

type OutboxRow = {
  id: string;
  aggregateId: string;
  type: string;
  payload: unknown;
  createdAt: Date;
  traceparent: string | null;
  tracestate: string | null;
  blocked: boolean;
};

const MAX_ERROR_LENGTH = 2_000;

/**
 * Events are claimed in the order the database numbered them, so clock skew between writers cannot reorder them.
 * Rows stay locked while the batch is published, so concurrent relays never send the same row. Delivery is at least
 * once: a crash after the broker ack republishes the same event ids.
 */
export class PrismaOutbox implements Outbox {
  constructor(
    private readonly db: PrismaClient,
    private readonly transactionTimeoutMs = 30_000,
  ) {}

  claim(limit: number, relay: (events: ClaimedEvent[]) => Promise<RelayedBatch>): Promise<RelayedBatch> {
    return this.db.$transaction(
      async (tx) => {
        const rows = await tx.$queryRaw<OutboxRow[]>`
          SELECT o."id"::text, o."aggregate_id"::text AS "aggregateId", o."type", o."payload",
            o."created_at" AS "createdAt", o."traceparent", o."tracestate",
            EXISTS (
              SELECT 1 FROM "outbox" p WHERE p."aggregate_id" = o."aggregate_id" AND p."parked_at" IS NOT NULL
            ) AS "blocked"
          FROM "outbox" o
          WHERE o."published_at" IS NULL AND o."parked_at" IS NULL
          ORDER BY o."seq"
          LIMIT ${limit}
          FOR UPDATE OF o SKIP LOCKED`;
        if (rows.length === 0) return { published: [], parked: [] };

        const result = await relay(rows.map(({ createdAt, ...row }) => ({ ...row, occurredAt: createdAt })));
        const now = new Date();
        if (result.published.length > 0) {
          await tx.outbox.updateMany({
            where: { id: { in: result.published.map((event) => event.id) } },
            data: { publishedAt: now },
          });
        }
        for (const { event, reason } of result.parked) {
          await tx.outbox.update({
            where: { id: event.id },
            data: { parkedAt: now, lastError: reason.slice(0, MAX_ERROR_LENGTH) },
          });
        }
        return result;
      },
      { timeout: this.transactionTimeoutMs },
    );
  }

  async backlog(): Promise<OutboxBacklog> {
    // One row, always: both columns are scalar subqueries.
    const [backlog] = await this.db.$queryRaw<[OutboxBacklog]>`
      SELECT
        COALESCE((
          SELECT EXTRACT(EPOCH FROM clock_timestamp() - "created_at") FROM "outbox"
          WHERE "published_at" IS NULL AND "parked_at" IS NULL
          ORDER BY "seq" LIMIT 1
        ), 0)::float8 AS "oldestPendingSeconds",
        (SELECT count(*) FROM "outbox" WHERE "parked_at" IS NOT NULL)::int AS "parked"`;
    return backlog;
  }
}
