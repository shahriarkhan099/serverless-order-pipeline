import { createReservation } from "../bootstrap/inventory.js";
import { loadInventoryWorkerConfig } from "../infrastructure/config.js";
import { createKafka, kafkaTopics } from "../infrastructure/kafka/kafka.js";
import { createShutdownHandler, onShutdownSignal } from "../infrastructure/lifecycle.js";
import { createLogger } from "../infrastructure/logger.js";
import { createTelemetry } from "../infrastructure/telemetry/otel.js";
import { createInventoryConsumer, startInventoryConsumer } from "../interfaces/kafka/inventory-consumer.js";

const service = "inventory-worker";
const config = loadInventoryWorkerConfig();
const logger = createLogger({ service, level: config.logLevel });
const telemetry = createTelemetry(service, config.telemetry);
const reservation = createReservation(config, telemetry.metrics);
const consumer = createInventoryConsumer(createKafka(config.kafka, logger), config.kafka.groupId);

await startInventoryConsumer(consumer, { topic: kafkaTopics.orders, reserve: reservation.reserve, logger });
logger.info("inventory worker started");

onShutdownSignal(
  createShutdownHandler(
    async () => {
      await consumer.disconnect();
      await reservation.close();
      await telemetry.shutdown();
    },
    { logger },
  ),
);
