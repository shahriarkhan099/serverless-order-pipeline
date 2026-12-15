import type { NewOrder, Order, Settlement } from "../domain/order.js";

export type Idempotency = { key: string; fingerprint: string };

export type PlaceOrderResult = { status: "created" | "replayed"; order: Order } | { status: "conflict" };

export interface OrderRepository {
  /**
   * Stores the order and its order.placed event in one transaction.
   * A key the customer already used returns the stored order, or a conflict when the request differs.
   */
  place(order: NewOrder, idempotency: Idempotency): Promise<PlaceOrderResult>;
  findById(id: string): Promise<Order | null>;
  /**
   * Settles a pending order and stores its order.confirmed or order.rejected event in one transaction.
   * Returns false, and changes nothing, when the order is no longer pending.
   */
  settle(id: string, settlement: Settlement): Promise<boolean>;
}

/** An event waiting in the outbox. Its id is the event id consumers deduplicate on. */
export type OutboxEvent = {
  id: string;
  type: string;
  aggregateId: string;
  payload: unknown;
  occurredAt: Date;
  /** W3C trace context of the transaction that wrote the event. */
  traceparent: string | null;
  tracestate: string | null;
};

export type ClaimedEvent = OutboxEvent & {
  /** An earlier event of the same aggregate is parked, and publishing this one would overtake it. */
  blocked: boolean;
};

export type ParkedEvent = { event: OutboxEvent; reason: string };

export type RelayedBatch = { published: OutboxEvent[]; parked: ParkedEvent[] };

export type OutboxBacklog = {
  /** Age of the oldest event that is neither published nor parked, 0 when there is none. */
  oldestPendingSeconds: number;
  parked: number;
};

export interface Outbox {
  /**
   * Locks up to `limit` pending events, oldest first, while `relay` runs, and records what it returns in the same
   * transaction. Other claims skip locked events. Nothing changes when `relay` throws.
   */
  claim(limit: number, relay: (events: ClaimedEvent[]) => Promise<RelayedBatch>): Promise<RelayedBatch>;
  backlog(): Promise<OutboxBacklog>;
}

/** The event itself can never be published, such as one larger than the broker accepts. Retrying does not help. */
export class UnpublishableEventError extends Error {
  override readonly name = "UnpublishableEventError";
}

export interface EventPublisher {
  /** Publishes the events in order. Throws UnpublishableEventError when one of them can never be published. */
  publish(events: readonly OutboxEvent[]): Promise<void>;
}

/** Records kept only for a retention period, such as published outbox rows. */
export interface ExpiringRecords {
  /** Deletes up to `limit` records older than `cutoff` and returns how many it deleted. */
  deleteBatch(cutoff: Date, limit: number): Promise<number>;
}

export type StockReservation = { orderId: string; sku: string; qty: number };

export type ReservationOutcome = "reserved" | "out_of_stock";

export interface Inventory {
  /** Decides each order once: a repeated order id returns the first outcome and leaves stock alone. */
  reserve(reservation: StockReservation): Promise<ReservationOutcome>;
}

/** Who is calling, as established by a verified access token. */
export type Caller = { id: string };

export type TokenVerifier = (token: string) => Promise<Caller>;

/** The token itself is at fault, so the caller gets a 401. Anything else, such as an unreachable key set, is ours. */
export class InvalidTokenError extends Error {
  override readonly name = "InvalidTokenError";
}

export type MetricAttributes = Readonly<Record<string, string>>;

export interface Metrics {
  count(name: string, value: number, attributes?: MetricAttributes): void;
  duration(name: string, seconds: number, attributes?: MetricAttributes): void;
  /** The current value of something, such as a queue's length. */
  gauge(name: string, value: number, attributes?: MetricAttributes): void;
}

/** Structured logging, fields first. */
export interface Log {
  info(fields: Record<string, unknown>, message: string): void;
  error(fields: Record<string, unknown>, message: string): void;
}
