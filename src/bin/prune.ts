import { pruneExpired } from "../application/prune.js";
import { loadPruneConfig } from "../infrastructure/config.js";
import { createLogger } from "../infrastructure/logger.js";
import { createPrismaClient } from "../infrastructure/prisma/client.js";
import { PrismaPublishedOutbox } from "../infrastructure/prisma/retention.js";

const config = loadPruneConfig();
const logger = createLogger({ service: "order-prune", level: config.logLevel });
const db = createPrismaClient(config.database);
const cutoff = new Date(Date.now() - config.retention.outboxDays * 86_400_000);

try {
  const outbox = await pruneExpired(new PrismaPublishedOutbox(db), cutoff, config.retention.batchSize);
  logger.info({ outbox }, "pruned expired records");
} catch (error) {
  logger.error({ err: error }, "prune failed");
  process.exitCode = 1;
} finally {
  await db.$disconnect();
}
