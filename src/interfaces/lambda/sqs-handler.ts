import type { SQSBatchItemFailure, SQSBatchResponse, SQSEvent } from "aws-lambda";
import type { Logger } from "pino";
import type { ReserveStock } from "../../application/reserve-stock.js";
import { traceProcess } from "../../shared/tracing.js";
import { readOrderEvent } from "../messaging/order-events.js";

/**
 * The pipe puts the CloudEvent itself in the message body. Failed records are reported for another receive;
 * malformed events and unknown orders keep failing until they reach the dead-letter queue for inspection.
 */
export function createSqsHandler(reserve: ReserveStock, logger: Logger) {
  return async (event: SQSEvent): Promise<SQSBatchResponse> => {
    const batchItemFailures: SQSBatchItemFailure[] = [];

    for (const record of event.Records) {
      const log = logger.child({ messageId: record.messageId });
      const message = readOrderEvent(record.body);

      if (message.kind === "ignored") {
        log.debug({ type: message.type }, "ignored order event");
        continue;
      }
      if (message.kind === "malformed") {
        log.warn({ reason: message.reason }, "malformed order event");
        batchItemFailures.push({ itemIdentifier: record.messageId });
        continue;
      }

      const placed = message.event;
      const ids = { eventId: placed.id, orderId: placed.data.orderId };
      const channel = { system: "aws_sqs", destination: queueName(record.eventSourceARN) };
      try {
        const handled = await traceProcess(placed, channel, async () => {
          const result = await reserve(ids.orderId);
          if (result === "unknown_order") {
            log.warn(ids, "order event names an unknown order");
            return false;
          }
          log.info({ ...ids, result }, "order event handled");
          return true;
        });
        if (!handled) batchItemFailures.push({ itemIdentifier: record.messageId });
      } catch (error) {
        log.error({ err: error, ...ids }, "stock reservation failed");
        batchItemFailures.push({ itemIdentifier: record.messageId });
      }
    }

    return { batchItemFailures };
  };
}

/** The queue name is the last part of its ARN. */
function queueName(arn: string): string {
  return arn.slice(arn.lastIndexOf(":") + 1);
}
