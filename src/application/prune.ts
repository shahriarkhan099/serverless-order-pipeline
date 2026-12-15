import type { ExpiringRecords } from "./ports.js";

/** Deletes in batches until nothing older than `cutoff` is left, so a large backlog never holds locks for long. */
export async function pruneExpired(records: ExpiringRecords, cutoff: Date, batchSize: number): Promise<number> {
  let total = 0;
  for (;;) {
    const deleted = await records.deleteBatch(cutoff, batchSize);
    total += deleted;
    if (deleted < batchSize) return total;
  }
}
