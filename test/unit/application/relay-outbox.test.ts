import assert from "node:assert/strict";
import { describe, test } from "node:test";
import {
  UnpublishableEventError,
  type ClaimedEvent,
  type EventPublisher,
  type Outbox,
  type OutboxBacklog,
  type OutboxEvent,
  type RelayedBatch,
} from "../../../src/application/ports.js";
import { relayBatch, relayOutbox } from "../../../src/application/relay-outbox.js";
import { RecordingMetrics } from "../../support/fakes.js";
import { recordingLogger, silentLogger } from "../../support/logger.js";

function anEvent(id: string, aggregateId = `order-${id}`, blocked = false): ClaimedEvent {
  return {
    id,
    type: "order.placed",
    aggregateId,
    payload: {},
    occurredAt: new Date(),
    traceparent: null,
    tracestate: null,
    blocked,
  };
}

/** Hands out the queued batches in turn, as claims would, and records what the relay settled. */
class ScriptedOutbox implements Outbox {
  readonly settled: RelayedBatch[] = [];

  constructor(
    private readonly batches: (ClaimedEvent[] | Error)[],
    private readonly onDrained: () => void = () => undefined,
    private readonly backlogs: OutboxBacklog = { oldestPendingSeconds: 4, parked: 1 },
  ) {}

  async claim(limit: number, relay: (events: ClaimedEvent[]) => Promise<RelayedBatch>): Promise<RelayedBatch> {
    const next = this.batches.shift();
    if (next instanceof Error) throw next;
    if (next === undefined) this.onDrained();
    const events = (next ?? []).slice(0, limit);
    const result = events.length === 0 ? { published: [], parked: [] } : await relay(events);
    this.settled.push(result);
    return result;
  }

  backlog(): Promise<OutboxBacklog> {
    return Promise.resolve(this.backlogs);
  }
}

class RecordingPublisher implements EventPublisher {
  readonly calls: string[][] = [];

  constructor(private readonly fail: (events: readonly OutboxEvent[]) => Error | undefined = () => undefined) {}

  publish(events: readonly OutboxEvent[]): Promise<void> {
    this.calls.push(events.map((event) => event.id));
    const error = this.fail(events);
    return error ? Promise.reject(error) : Promise.resolve();
  }
}

const ids = (events: OutboxEvent[]) => events.map((event) => event.id);
const parkedIds = ({ parked }: RelayedBatch) => parked.map(({ event, reason }) => [event.id, reason]);

describe("relayOutbox", () => {
  test("drains full batches back to back, waits once caught up, reports the backlog, and stops on abort", async () => {
    const stop = new AbortController();
    const full = [anEvent("1"), anEvent("2")];
    const outbox = new ScriptedOutbox([full, full, [anEvent("3")]], () => stop.abort());
    const metrics = new RecordingMetrics();
    const waits: number[] = [];

    await relayOutbox(outbox, new RecordingPublisher(), {
      batchSize: 2,
      idleDelayMs: 100,
      maxRetryDelayMs: 1_000,
      signal: stop.signal,
      metrics,
      log: silentLogger,
      wait: (ms) => {
        waits.push(ms);
        return Promise.resolve();
      },
    });

    assert.deepEqual(waits, [100, 100]);
    assert.deepEqual(
      metrics.recorded.filter(({ name }) => name === "outbox.events.published").map(({ value }) => value),
      [2, 2, 1],
    );
    const gauges = metrics.recorded.filter(({ kind }) => kind === "gauge");
    assert.equal(gauges.length, 8);
    assert.deepEqual(
      gauges.slice(0, 2).map(({ name, value }) => [name, value]),
      [
        ["outbox.oldest_pending.age", 4],
        ["outbox.parked", 1],
      ],
    );
  });

  test("backs off a failing outbox exponentially up to the cap, and starts over after a success", async () => {
    const stop = new AbortController();
    const down = new Error("broker down");
    const outbox = new ScriptedOutbox([down, down, down, down, [anEvent("1")], down], () => stop.abort());
    const metrics = new RecordingMetrics();
    const { logger, lines } = recordingLogger();
    const waits: number[] = [];

    await relayOutbox(outbox, new RecordingPublisher(), {
      batchSize: 10,
      idleDelayMs: 100,
      maxRetryDelayMs: 500,
      signal: stop.signal,
      metrics,
      log: logger,
      wait: (ms) => {
        waits.push(ms);
        return Promise.resolve();
      },
    });

    assert.deepEqual(waits, [100, 200, 400, 500, 100, 100, 100]);
    assert.equal(metrics.recorded.filter(({ name }) => name === "outbox.batches.failed").length, 5);
    const failed = lines.filter((line) => line.msg === "outbox batch failed");
    assert.deepEqual(
      failed.map((line) => line.retryInMs),
      [100, 200, 400, 500, 100],
    );
  });

  test("parks what can never be published, counts it, and logs each event", async () => {
    const stop = new AbortController();
    const outbox = new ScriptedOutbox([[anEvent("1", "order-a", true)]], () => stop.abort());
    const metrics = new RecordingMetrics();
    const { logger, lines } = recordingLogger();

    await relayOutbox(outbox, new RecordingPublisher(), {
      batchSize: 10,
      idleDelayMs: 1,
      maxRetryDelayMs: 1,
      signal: stop.signal,
      metrics,
      log: logger,
    });

    assert.deepEqual(
      metrics.recorded.filter(({ name }) => name === "outbox.events.parked").map(({ value }) => value),
      [1],
    );
    const parked = lines.find((line) => line.msg === "parked outbox event");
    assert.deepEqual(
      [parked?.eventId, parked?.aggregateId, parked?.reason],
      ["1", "order-a", "an earlier event of the same aggregate is parked"],
    );
  });

  test("returns promptly when aborted during the idle wait", async () => {
    const stop = new AbortController();
    const started = Date.now();
    const outbox = new ScriptedOutbox([], () => setImmediate(() => stop.abort()));

    await relayOutbox(outbox, new RecordingPublisher(), {
      batchSize: 10,
      idleDelayMs: 60_000,
      maxRetryDelayMs: 60_000,
      signal: stop.signal,
      metrics: new RecordingMetrics(),
      log: silentLogger,
    });

    assert.ok(Date.now() - started < 5_000);
  });
});

describe("relayBatch", () => {
  test("publishes a whole batch with one call", async () => {
    const publisher = new RecordingPublisher();
    const outbox = new ScriptedOutbox([[anEvent("1"), anEvent("2")]]);

    const result = await relayBatch(outbox, publisher, 10);

    assert.deepEqual(publisher.calls, [["1", "2"]]);
    assert.deepEqual([ids(result.published), result.parked], [["1", "2"], []]);
  });

  test("parks an unpublishable event and the later events of its aggregate, and publishes the rest in order", async () => {
    const tooLarge = (events: readonly OutboxEvent[]) =>
      events.some((event) => event.id === "2") ? new UnpublishableEventError("Message size too large") : undefined;
    const publisher = new RecordingPublisher(tooLarge);
    const outbox = new ScriptedOutbox([
      [anEvent("1", "a"), anEvent("2", "b"), anEvent("3", "c"), anEvent("4", "b"), anEvent("5", "a")],
    ]);

    const result = await relayBatch(outbox, publisher, 10);

    assert.deepEqual(publisher.calls, [["1", "2", "3", "4", "5"], ["1"], ["2"], ["3"], ["5"]]);
    assert.deepEqual(ids(result.published), ["1", "3", "5"]);
    assert.deepEqual(parkedIds(result), [
      ["2", "Message size too large"],
      ["4", "an earlier event of the same aggregate is parked"],
    ]);
  });

  test("parks events whose aggregate already has a parked event without publishing them", async () => {
    const publisher = new RecordingPublisher();
    const outbox = new ScriptedOutbox([[anEvent("1", "a", true), anEvent("2", "b")], [anEvent("3", "a", true)]]);

    const first = await relayBatch(outbox, publisher, 10);
    const second = await relayBatch(outbox, publisher, 10);

    assert.deepEqual(publisher.calls, [["2"]]);
    assert.deepEqual([ids(first.published), parkedIds(first)[0]?.[0]], [["2"], "1"]);
    assert.deepEqual([ids(second.published), parkedIds(second)[0]?.[0]], [[], "3"]);
  });

  test("gives up the whole batch when the broker fails, before or while finding the unpublishable event", async () => {
    const outage = new Error("all brokers down");
    const before = new RecordingPublisher(() => outage);
    let calls = 0;
    const during = new RecordingPublisher(() => {
      calls += 1;
      return calls === 1 ? new UnpublishableEventError("too large") : outage;
    });

    await assert.rejects(relayBatch(new ScriptedOutbox([[anEvent("1")]]), before, 10), outage);
    await assert.rejects(relayBatch(new ScriptedOutbox([[anEvent("1"), anEvent("2")]]), during, 10), outage);
  });
});
