import { SecretsManagerClient } from "@aws-sdk/client-secrets-manager";
import { createReservation } from "../../bootstrap/inventory.js";
import { loadReservationConfig } from "../../infrastructure/config.js";
import { resolveDatabaseUrl } from "../../infrastructure/database-secret.js";
import { createLogger } from "../../infrastructure/logger.js";
import { EmfMetrics } from "../../infrastructure/telemetry/emf-metrics.js";
import { createSqsHandler } from "../../interfaces/lambda/sqs-handler.js";

const service = "inventory-reservation";
const config = loadReservationConfig(await resolveDatabaseUrl(process.env, new SecretsManagerClient({})));
const logger = createLogger({ service, level: config.logLevel });
const metrics = new EmfMetrics({ namespace: "OrderPipeline", serviceName: service });

// Built once per execution environment so warm invocations reuse the database pool and the DynamoDB connection.
export const handler = createSqsHandler(createReservation(config, metrics).reserve, logger);
