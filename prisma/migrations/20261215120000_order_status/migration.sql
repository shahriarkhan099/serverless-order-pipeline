-- An order stays pending until its stock reservation confirms or rejects it.
-- Orders placed before this migration start as pending. Replaying orders.events settles them, because every step of
-- a reservation is idempotent.
CREATE TYPE "OrderStatus" AS ENUM ('pending', 'confirmed', 'rejected');
CREATE TYPE "RejectionReason" AS ENUM ('out_of_stock');

ALTER TABLE "orders"
  ADD COLUMN "status" "OrderStatus" NOT NULL DEFAULT 'pending',
  ADD COLUMN "rejection_reason" "RejectionReason",
  ADD COLUMN "settled_at" TIMESTAMPTZ(3),
  ADD CONSTRAINT "orders_settled_once_not_pending" CHECK (("status" = 'pending') = ("settled_at" IS NULL)),
  ADD CONSTRAINT "orders_reason_only_when_rejected" CHECK (("status" = 'rejected') = ("rejection_reason" IS NOT NULL));
