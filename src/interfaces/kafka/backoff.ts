import type { KafkaJS } from "@confluentinc/kafka-javascript";

type MessageHandler = (payload: KafkaJS.EachMessagePayload) => Promise<void>;

export type BackoffOptions = { initialMs: number; maxMs: number };

/**
 * After a failure, pauses the message's partition for an exponentially growing delay. The client redelivers the
 * message once the partition resumes, so an outage is retried at a falling rate instead of in a tight loop, and
 * other partitions keep flowing meanwhile.
 */
export function withBackoff(
  handle: MessageHandler,
  { initialMs, maxMs }: BackoffOptions = { initialMs: 500, maxMs: 30_000 },
): MessageHandler {
  const failures = new Map<string, number>();

  return async (payload) => {
    const partition = `${payload.topic}/${payload.partition}`;
    try {
      await handle(payload);
      failures.delete(partition);
    } catch (error) {
      const attempt = (failures.get(partition) ?? 0) + 1;
      failures.set(partition, attempt);
      const resume = payload.pause();
      const timer = setTimeout(
        () => {
          try {
            resume();
          } catch {
            // The consumer disconnected while the partition was paused.
          }
        },
        Math.min(maxMs, initialMs * 2 ** (attempt - 1)),
      );
      timer.unref();
      throw error;
    }
  };
}
