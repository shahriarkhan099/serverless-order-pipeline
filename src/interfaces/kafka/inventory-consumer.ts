import type { KafkaJS } from "@confluentinc/kafka-javascript";
import type { Logger } from "pino";
import type { ReserveStock } from "../../application/reserve-stock.js";
import { traceProcess } from "../../shared/tracing.js";
import { readOrderEvent } from "../messaging/order-events.js";
import { withBackoff } from "./backoff.js";

type MessageSource = Pick<KafkaJS.EachMessagePayload, "topic" | "partition" | "message">;

/** A new consumer group starts from the oldest retained event, so no order is left without a reservation. */
export function createInventoryConsumer(kafka: KafkaJS.Kafka, groupId: string): KafkaJS.Consumer {
  return kafka.consumer({ kafkaJS: { groupId, fromBeginning: true } });
}

export async function startInventoryConsumer(
  consumer: KafkaJS.Consumer,
  { topic, reserve, logger }: { topic: string; reserve: ReserveStock; logger: Logger },
): Promise<void> {
  await consumer.connect();
  await consumer.subscribe({ topics: [topic] });
  await consumer.run({ eachMessage: withBackoff((payload) => handleOrderMessage(payload, reserve, logger)) });
}

/**
 * A failed reservation throws, so its offset is not committed and the event is redelivered. Events that can never
 * succeed, malformed ones and those naming an unknown order, are logged and skipped so they cannot block the partition.
 */
export async function handleOrderMessage(
  { topic, partition, message }: MessageSource,
  reserve: ReserveStock,
  logger: Logger,
): Promise<void> {
  const log = logger.child({ topic, partition, offset: message.offset });
  const read = readOrderEvent(message.value?.toString("utf8") ?? "");

  switch (read.kind) {
    case "ignored":
      log.debug({ type: read.type }, "ignored order event");
      return;
    case "malformed":
      log.warn({ reason: read.reason }, "dropped malformed order event");
      return;
    case "order.placed": {
      const { event } = read;
      const ids = { eventId: event.id, orderId: event.data.orderId };
      await traceProcess(event, { system: "kafka", destination: topic }, async () => {
        const result = await reserve(ids.orderId);
        if (result === "unknown_order") {
          log.warn(ids, "dropped event for an unknown order");
        } else {
          log.info({ ...ids, result }, "order event handled");
        }
      });
    }
  }
}
