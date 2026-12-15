import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { createShutdownHandler, onShutdownSignal } from "../../../src/infrastructure/lifecycle.js";
import { silentLogger } from "../../support/logger.js";

describe("createShutdownHandler", () => {
  test("closes resources once and exits cleanly", async () => {
    const exits: number[] = [];
    let closed = 0;
    const shutdown = createShutdownHandler(
      () => {
        closed += 1;
        return Promise.resolve();
      },
      { logger: silentLogger, exit: (code) => exits.push(code) },
    );

    await shutdown("SIGTERM");
    await shutdown("SIGINT");

    assert.equal(closed, 1);
    assert.deepEqual(exits, [0]);
  });

  test("exits with the requested code, or 1 when closing fails", async () => {
    const exits: number[] = [];
    const exit = (code: number) => exits.push(code);
    await createShutdownHandler(() => Promise.resolve(), { logger: silentLogger, exit })("crash", 1);
    await createShutdownHandler(() => Promise.reject(new Error("stuck")), { logger: silentLogger, exit })("SIGTERM");
    assert.deepEqual(exits, [1, 1]);
  });

  test("exits the process by default", async (t) => {
    const exit = t.mock.method(process, "exit", () => undefined as never);
    await createShutdownHandler(() => Promise.resolve(), { logger: silentLogger })("SIGTERM");
    assert.deepEqual(exit.mock.calls[0]?.arguments, [0]);
  });

  test("forces exit when closing takes longer than the timeout", async () => {
    const exits: number[] = [];
    let finishClose: () => void = () => undefined;
    const shutdown = createShutdownHandler(() => new Promise<void>((resolve) => (finishClose = resolve)), {
      logger: silentLogger,
      timeoutMs: 5,
      exit: (code) => exits.push(code),
    });

    const pending = shutdown("SIGTERM");
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.deepEqual(exits, [1]);
    finishClose();
    await pending;
  });
});

describe("onShutdownSignal", () => {
  test("runs the handler for SIGINT and SIGTERM", async () => {
    const before = { SIGINT: process.listeners("SIGINT"), SIGTERM: process.listeners("SIGTERM") };
    const received: string[] = [];
    onShutdownSignal((signal) => {
      received.push(signal);
      return Promise.resolve();
    });

    process.emit("SIGTERM", "SIGTERM");
    process.emit("SIGINT", "SIGINT");
    await new Promise((resolve) => setImmediate(resolve));

    assert.deepEqual(received, ["SIGTERM", "SIGINT"]);
    for (const signal of ["SIGINT", "SIGTERM"] as const) {
      for (const listener of process.listeners(signal)) {
        if (!before[signal].includes(listener)) process.off(signal, listener);
      }
    }
  });
});
