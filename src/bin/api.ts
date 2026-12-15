import type { Server } from "node:http";
import { orderService } from "../application/orders.js";
import { remoteKeys, tokenVerifier } from "../infrastructure/auth/token-verifier.js";
import { loadApiConfig } from "../infrastructure/config.js";
import { createShutdownHandler, onShutdownSignal } from "../infrastructure/lifecycle.js";
import { createLogger } from "../infrastructure/logger.js";
import { createPrismaClient } from "../infrastructure/prisma/client.js";
import { PrismaOrderRepository } from "../infrastructure/prisma/order-repository.js";
import { createTelemetry } from "../infrastructure/telemetry/otel.js";
import { createApp } from "../interfaces/http/app.js";

const service = "order-api";
const config = loadApiConfig();
const logger = createLogger({ service, level: config.logLevel });
const telemetry = createTelemetry(service, config.telemetry);
const db = createPrismaClient(config.database);

const app = createApp({
  orders: orderService(new PrismaOrderRepository(db)),
  verifyToken: tokenVerifier(config.auth, remoteKeys(config.auth.jwksUrl)),
  readiness: async () => {
    await db.$queryRaw`SELECT 1`;
  },
  metrics: telemetry.metrics,
  logger,
});

const server = app.listen(config.port, (error) => {
  if (error) {
    logger.fatal({ err: error }, "failed to start");
    process.exit(1);
  }
  logger.info({ port: config.port }, "listening");
});
// A load balancer reuses idle connections for up to 60 seconds, so Node must not close them first.
server.keepAliveTimeout = 65_000;
server.headersTimeout = 66_000;

onShutdownSignal(
  createShutdownHandler(
    async () => {
      await closeServer(server);
      await db.$disconnect();
      await telemetry.shutdown();
    },
    { logger },
  ),
);

function closeServer(target: Server): Promise<void> {
  return new Promise((resolve, reject) => {
    target.close((error) => (error ? reject(error) : resolve()));
  });
}
