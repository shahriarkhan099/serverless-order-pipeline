import { parseArgs } from "node:util";
import { z } from "zod";
import { createInventory } from "../bootstrap/inventory.js";
import { loadInventoryConfig } from "../infrastructure/config.js";

const usage = "usage: npm run inventory:restock -- --sku <sku> --qty <positive integer>";

const { values } = parseArgs({
  options: { sku: { type: "string" }, qty: { type: "string" } },
  strict: true,
});
const args = z
  .object({ sku: z.string().trim().min(1).max(80), qty: z.coerce.number().int().positive() })
  .safeParse(values);
if (!args.success) {
  console.error(usage);
  process.exit(2);
}

const available = await createInventory(loadInventoryConfig()).restock(args.data.sku, args.data.qty);
console.log(JSON.stringify({ sku: args.data.sku, available }));
