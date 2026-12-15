-- Orders belong to a customer, and an idempotency key is unique per customer instead of globally.
-- Rows written before this migration have no customer, so they are assigned to 'unassigned'.
ALTER TABLE "orders"
  ALTER COLUMN "id" SET DATA TYPE UUID USING "id"::uuid,
  ALTER COLUMN "created_at" SET DATA TYPE TIMESTAMPTZ(3) USING "created_at" AT TIME ZONE 'UTC',
  ADD COLUMN "customer_id" TEXT NOT NULL DEFAULT 'unassigned',
  ADD COLUMN "request_hash" TEXT;

-- Matches the fingerprint the API computes, so replays of existing orders keep working.
UPDATE "orders"
SET "request_hash" = encode(sha256(convert_to('[' || to_json("sku")::text || ',' || "qty" || ']', 'UTF8')), 'hex');

ALTER TABLE "orders"
  ALTER COLUMN "customer_id" DROP DEFAULT,
  ALTER COLUMN "request_hash" SET NOT NULL,
  ADD CONSTRAINT "orders_qty_positive" CHECK ("qty" > 0);

DROP INDEX "orders_idempotency_key_key";
CREATE UNIQUE INDEX "orders_customer_idempotency_key" ON "orders"("customer_id", "idempotency_key");

-- Outbox ids become CloudEvent ids. Existing ids keep their relative order and sort before every new UUIDv7.
ALTER TABLE "outbox" ALTER COLUMN "id" DROP DEFAULT;
ALTER TABLE "outbox"
  ALTER COLUMN "id" SET DATA TYPE UUID USING ('00000000-0000-7000-8000-' || lpad(to_hex("id"), 12, '0'))::uuid,
  ALTER COLUMN "aggregate_id" SET DATA TYPE UUID USING "aggregate_id"::uuid,
  ALTER COLUMN "created_at" SET DATA TYPE TIMESTAMPTZ(3) USING "created_at" AT TIME ZONE 'UTC',
  ALTER COLUMN "published_at" SET DATA TYPE TIMESTAMPTZ(3) USING "published_at" AT TIME ZONE 'UTC';
DROP SEQUENCE "outbox_id_seq";

UPDATE "outbox"
SET "payload" = "payload" || jsonb_build_object('orderId', "aggregate_id", 'customerId', 'unassigned')
WHERE "type" = 'order.placed';
