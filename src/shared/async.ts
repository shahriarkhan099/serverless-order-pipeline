import { setTimeout } from "node:timers/promises";

/** Resolves after `ms`, or as soon as `signal` aborts. Abort is the only way the timer rejects. */
export async function sleep(ms: number, signal: AbortSignal): Promise<void> {
  await setTimeout(ms, undefined, { signal }).catch(() => undefined);
}
