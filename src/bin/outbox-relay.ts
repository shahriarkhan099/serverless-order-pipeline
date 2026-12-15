import { relayOutbox } from "../application/relay-outbox.js";
import { loadRelayConfig } from "../infrastructure/config.js";
import { createKafka, createProducer, KafkaEventPublisher, kafkaTopics } from "../infrastructure/kafka/kafka.js";
import { createShutdownHandler, onShutdownSignal } from "../infrastructure/lifecycle.js";
import { createLogger } from "../infrastructure/logger.js";
import { createPrismaClient } from "../infrastructure/prisma/client.js";
import { PrismaOutbox } from "../infrastructure/prisma/outbox.js";
import { createTelemetry } from "../infrastructure/telemetry/otel.js";

const service = "order-outbox-relay";
const config = loadRelayConfig();
const logger = createLogger({ service, level: config.logLevel });
const telemetry = createTelemetry(service, config.telemetry);
const db = createPrismaClient(config.database);
const producer = createProducer(createKafka(config.kafka, logger), config.outbox.publishTimeoutMs);
await producer.connect();

const stop = new AbortController();
const running = relayOutbox(
  new PrismaOutbox(db, config.outbox.transactionTimeoutMs),
  new KafkaEventPublisher(producer, { topic: kafkaTopics.orders, source: "/order-pipeline" }),
  {
    batchSize: config.outbox.batchSize,
    idleDelayMs: config.outbox.pollIntervalMs,
    maxRetryDelayMs: config.outbox.maxRetryDelayMs,
    signal: stop.signal,
    metrics: telemetry.metrics,
    log: logger,
  },
);
logger.info("outbox relay started");

onShutdownSignal(
  createShutdownHandler(
    async () => {
      stop.abort();
      await running;
      await producer.disconnect();
      await db.$disconnect();
      await telemetry.shutdown();
    },
    { logger },
  ),
);
