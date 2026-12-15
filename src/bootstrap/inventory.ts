import type { Metrics } from "../application/ports.js";
import { stockReservation, type ReserveStock } from "../application/reserve-stock.js";
import type { InventoryConfig, ReservationConfig } from "../infrastructure/config.js";
import { createDocumentClient, DynamoInventory } from "../infrastructure/dynamodb/inventory.js";
import { createPrismaClient } from "../infrastructure/prisma/client.js";
import { PrismaOrderRepository } from "../infrastructure/prisma/order-repository.js";

export type Reservation = {
  reserve: ReserveStock;
  close: () => Promise<void>;
};

export function createInventory({ inventory }: InventoryConfig): DynamoInventory {
  return new DynamoInventory(createDocumentClient(inventory.endpoint), inventory.tables);
}

/** Wires stock reservation for both the Kafka worker and the Lambda function. */
export function createReservation(config: ReservationConfig, metrics: Metrics): Reservation {
  const db = createPrismaClient(config.database);
  return {
    reserve: stockReservation(new PrismaOrderRepository(db), createInventory(config), metrics),
    close: () => db.$disconnect(),
  };
}
