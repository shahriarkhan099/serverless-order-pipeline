import { sleep } from "../shared/async.js";
import {
  UnpublishableEventError,
  type ClaimedEvent,
  type EventPublisher,
  type Log,
  type Metrics,
  type Outbox,
  type ParkedEvent,
  type RelayedBatch,
} from "./ports.js";

export type RelayOptions = {
  batchSize: number;
  idleDelayMs: number;
  /** Failed batches are retried after a delay that doubles from `idleDelayMs` up to this cap. */
  maxRetryDelayMs: number;
  signal: AbortSignal;
  metrics: Metrics;
  log: Log;
  wait?: (ms: number, signal: AbortSignal) => Promise<void>;
};

const FOLLOWS_PARKED = "an earlier event of the same aggregate is parked";

/**
 * Drains the outbox until `signal` aborts. Waits when caught up, and backs off while batches keep failing, such as
 * during a broker outage. Reports the backlog on every pass, so a relay that stops passing also stops reporting.
 */
export async function relayOutbox(outbox: Outbox, publisher: EventPublisher, options: RelayOptions): Promise<void> {
  const { batchSize, idleDelayMs, maxRetryDelayMs, signal, metrics, log, wait = sleep } = options;
  let failures = 0;

  while (!signal.aborted) {
    let claimed: number;
    try {
      const backlog = await outbox.backlog();
      metrics.gauge("outbox.oldest_pending.age", backlog.oldestPendingSeconds);
      metrics.gauge("outbox.parked", backlog.parked);

      const { published, parked } = await relayBatch(outbox, publisher, batchSize);
      if (published.length > 0) {
        metrics.count("outbox.events.published", published.length);
        log.info({ count: published.length }, "published outbox batch");
      }
      if (parked.length > 0) {
        metrics.count("outbox.events.parked", parked.length);
        for (const { event, reason } of parked) {
          log.error(
            { eventId: event.id, aggregateId: event.aggregateId, type: event.type, reason },
            "parked outbox event",
          );
        }
      }
      claimed = published.length + parked.length;
      failures = 0;
    } catch (error) {
      failures += 1;
      const retryInMs = Math.min(maxRetryDelayMs, idleDelayMs * 2 ** (failures - 1));
      metrics.count("outbox.batches.failed", 1);
      log.error({ err: error, failures, retryInMs }, "outbox batch failed");
      await wait(retryInMs, signal);
      continue;
    }
    if (claimed < batchSize) await wait(idleDelayMs, signal);
  }
}

/**
 * Publishes one batch in order. An event that can never be published is parked, together with the later events of
 * its aggregate so they cannot overtake it, and every other event still goes out.
 */
export function relayBatch(outbox: Outbox, publisher: EventPublisher, limit: number): Promise<RelayedBatch> {
  return outbox.claim(limit, (events) => publishInOrder(publisher, events));
}

async function publishInOrder(publisher: EventPublisher, events: ClaimedEvent[]): Promise<RelayedBatch> {
  const parked: ParkedEvent[] = events.filter((event) => event.blocked).map((event) => parkAfter(event));
  const ready = events.filter((event) => !event.blocked);
  if (ready.length === 0) return { published: [], parked };

  try {
    await publisher.publish(ready);
    return { published: ready, parked };
  } catch (error) {
    if (!(error instanceof UnpublishableEventError)) throw error;
  }

  // One at a time finds the culprit. Events the failed batch already delivered go out again, which consumers dedupe.
  const published = [];
  const stuck = new Set<string>();
  for (const event of ready) {
    if (stuck.has(event.aggregateId)) {
      parked.push(parkAfter(event));
      continue;
    }
    try {
      await publisher.publish([event]);
      published.push(event);
    } catch (error) {
      if (!(error instanceof UnpublishableEventError)) throw error;
      parked.push({ event, reason: error.message });
      stuck.add(event.aggregateId);
    }
  }
  return { published, parked };
}

function parkAfter(event: ClaimedEvent): ParkedEvent {
  return { event, reason: FOLLOWS_PARKED };
}
