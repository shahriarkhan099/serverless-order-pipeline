-- The trace that wrote an event travels with it, so whoever consumes the event can continue that trace.
ALTER TABLE "outbox"
  ADD COLUMN "traceparent" TEXT,
  ADD COLUMN "tracestate" TEXT;
