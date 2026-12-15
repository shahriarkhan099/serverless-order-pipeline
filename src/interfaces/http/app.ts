import express, { type Express } from "express";
import type { Logger } from "pino";
import { pinoHttp } from "pino-http";
import type { OrderService } from "../../application/orders.js";
import type { Metrics, TokenVerifier } from "../../application/ports.js";
import { authenticate } from "./authenticate.js";
import { errorHandler, notFound } from "./errors.js";
import { healthRoutes } from "./health-routes.js";
import { orderRoutes } from "./order-routes.js";
import { requestId } from "./request-id.js";
import { requestTelemetry } from "./request-telemetry.js";

export type AppDependencies = {
  orders: OrderService;
  verifyToken: TokenVerifier;
  readiness: () => Promise<void>;
  metrics: Metrics;
  logger: Logger;
};

export function createApp({ orders, verifyToken, readiness, metrics, logger }: AppDependencies): Express {
  const app = express();
  app.disable("x-powered-by");

  app.use(healthRoutes(readiness, logger));
  app.use(requestTelemetry(metrics));
  app.use(pinoHttp({ logger, genReqId: requestId }));

  // Everything past the health checks needs a valid token, so a new route is protected by default.
  app.use(authenticate(verifyToken));
  app.use(orderRoutes(orders));

  app.use(notFound);
  app.use(errorHandler);
  return app;
}
