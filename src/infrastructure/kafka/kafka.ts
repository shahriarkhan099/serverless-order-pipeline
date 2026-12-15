import { KafkaJS } from "@confluentinc/kafka-javascript";
import { UnpublishableEventError, type EventPublisher, type OutboxEvent } from "../../application/ports.js";
import { CLOUD_EVENT_CONTENT_TYPE, type CloudEvent } from "../../shared/cloud-event.js";
import { traceSend } from "../../shared/tracing.js";
import type { KafkaConfig } from "../config.js";
import type { Logger } from "../logger.js";

export type Kafka = KafkaJS.Kafka;
export type Producer = KafkaJS.Producer;
export type Consumer = KafkaJS.Consumer;
export type EachMessagePayload = KafkaJS.EachMessagePayload;

export const kafkaTopics = {
  orders: "orders.events",
} as const;

export function createKafka(config: KafkaConfig, logger: Logger): Kafka {
  return new KafkaJS.Kafka(clientConfig(config, logger));
}

export function clientConfig(
  { brokers, clientId, credentials }: KafkaConfig,
  logger: Logger,
): KafkaJS.CommonConstructorConfig {
  return {
    kafkaJS: {
      brokers,
      clientId,
      ...(credentials && { ssl: true, sasl: { mechanism: "scram-sha-512", ...credentials } }),
      logLevel: KafkaJS.logLevel.WARN,
      logger: kafkaLogger(logger),
    },
  };
}

/**
 * Idempotent and acknowledged by every in-sync replica, so a retried send neither duplicates nor reorders events.
 * A send gives up after `sendTimeoutMs`, which the relay keeps inside its transaction and database timeouts, so an
 * outage cannot keep outbox rows locked.
 */
export function createProducer(kafka: Kafka, sendTimeoutMs: number): Producer {
  return kafka.producer({
    "message.timeout.ms": sendTimeoutMs,
    kafkaJS: { idempotent: true, acks: -1, allowAutoTopicCreation: false },
  });
}

export type OutboundMessage = { key: string; value: string; headers: Record<string, string> };

export type Destination = { topic: string; source: string };

// Faults of a record itself. Any other error, such as an unreachable or unauthorised broker, affects every record.
const RECORD_FAULTS = new Set<number>([
  KafkaJS.ErrorCodes.ERR_MSG_SIZE_TOO_LARGE,
  KafkaJS.ErrorCodes.ERR_INVALID_RECORD,
]);

/** Publishes outbox events as CloudEvents in structured JSON mode, keyed by aggregate so each one's events stay in order. */
export class KafkaEventPublisher implements EventPublisher {
  constructor(
    private readonly producer: Pick<Producer, "send">,
    private readonly destination: Destination,
  ) {}

  async publish(events: readonly OutboxEvent[]): Promise<void> {
    const { topic } = this.destination;
    const messages = events.map((event) => this.toMessage(event));
    await traceSend({ system: "kafka", destination: topic }, events, async () => {
      try {
        await this.producer.send({ topic, messages });
      } catch (error) {
        if (isRecordFault(error)) throw new UnpublishableEventError(error.message, { cause: error });
        throw error;
      }
    });
  }

  private toMessage(event: OutboxEvent): OutboundMessage {
    const envelope: CloudEvent<unknown> = {
      specversion: "1.0",
      id: event.id,
      source: this.destination.source,
      type: event.type,
      subject: event.aggregateId,
      time: event.occurredAt.toISOString(),
      datacontenttype: "application/json",
      data: event.payload,
      ...(event.traceparent && { traceparent: event.traceparent }),
      ...(event.tracestate && { tracestate: event.tracestate }),
    };
    return {
      key: event.aggregateId,
      value: JSON.stringify(envelope),
      headers: { "content-type": CLOUD_EVENT_CONTENT_TYPE },
    };
  }
}

function isRecordFault(error: unknown): error is Error & { code: number } {
  return error instanceof Error && "code" in error && typeof error.code === "number" && RECORD_FAULTS.has(error.code);
}

export function kafkaLogger(logger: Logger): KafkaJS.Logger {
  const log = logger.child({ component: "kafka" });
  const write =
    (level: "error" | "warn" | "info" | "debug") =>
    (message: string, extra?: object): void => {
      log[level](extra ?? {}, message);
    };
  const adapter: KafkaJS.Logger = {
    error: write("error"),
    warn: write("warn"),
    info: write("info"),
    debug: write("debug"),
    namespace: () => adapter,
    // The service's own log level decides what is written.
    setLogLevel: () => undefined,
  };
  return adapter;
}
