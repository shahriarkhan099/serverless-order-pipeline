import type { Logger } from "./logger.js";

export type ShutdownOptions = {
  logger: Logger;
  timeoutMs?: number;
  exit?: (code: number) => void;
};

/** Builds an idempotent signal handler that closes resources, then exits; a stuck close is cut off after `timeoutMs`. */
export function createShutdownHandler(close: () => Promise<void>, options: ShutdownOptions) {
  const { logger, timeoutMs = 10_000, exit = (code: number) => process.exit(code) } = options;
  let started = false;

  return async (reason: string, exitCode = 0): Promise<void> => {
    if (started) return;
    started = true;
    logger.info({ reason }, "shutting down");

    const timer = setTimeout(() => {
      logger.error({ timeoutMs }, "shutdown timed out");
      exit(1);
    }, timeoutMs);
    timer.unref();

    let code = exitCode;
    try {
      await close();
    } catch (error) {
      logger.error({ err: error }, "shutdown failed");
      code = 1;
    }
    clearTimeout(timer);
    exit(code);
  };
}

export function onShutdownSignal(handler: (signal: NodeJS.Signals) => Promise<void>): void {
  for (const signal of ["SIGINT", "SIGTERM"] as const) {
    process.once(signal, (received) => void handler(received));
  }
}
