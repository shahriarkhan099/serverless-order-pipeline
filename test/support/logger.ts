import { pino } from "pino";
import type { Logger } from "../../src/infrastructure/logger.js";

export type LogLine = { level: number; msg: string } & Record<string, unknown>;

export const silentLogger: Logger = pino({ level: "silent" });

export function recordingLogger(): { logger: Logger; lines: LogLine[] } {
  const lines: LogLine[] = [];
  const logger = pino(
    { level: "trace" },
    {
      write: (line: string) => {
        lines.push(JSON.parse(line) as LogLine);
      },
    },
  );
  return { logger, lines };
}
