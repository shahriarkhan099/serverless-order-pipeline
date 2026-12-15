-- The relay publishes in the order the database numbers rows, not by ids that application clocks generate. Existing
-- rows are numbered in the order they would have been published, by id. Rows that can never be published are parked.
-- Adds only defaulted or nullable columns, so the running release keeps working, in one transaction so that no row
-- is inserted between the numbering and the default.
BEGIN;

CREATE SEQUENCE "outbox_seq_seq";

ALTER TABLE "outbox"
  ADD COLUMN "seq" BIGINT,
  ADD COLUMN "parked_at" TIMESTAMPTZ(3),
  ADD COLUMN "last_error" TEXT;

UPDATE "outbox"
SET "seq" = numbered."seq"
FROM (SELECT "id", row_number() OVER (ORDER BY "id") AS "seq" FROM "outbox") AS numbered
WHERE "outbox"."id" = numbered."id";

SELECT setval('"outbox_seq_seq"', COALESCE(MAX("seq"), 0) + 1, false) FROM "outbox";

ALTER TABLE "outbox"
  ALTER COLUMN "seq" SET DEFAULT nextval('"outbox_seq_seq"'),
  ALTER COLUMN "seq" SET NOT NULL;
ALTER SEQUENCE "outbox_seq_seq" OWNED BY "outbox"."seq";

CREATE INDEX "outbox_pending_seq" ON "outbox"("seq") WHERE (published_at IS NULL AND parked_at IS NULL);
CREATE INDEX "outbox_parked_aggregate" ON "outbox"("aggregate_id") WHERE (parked_at IS NOT NULL);

COMMIT;
