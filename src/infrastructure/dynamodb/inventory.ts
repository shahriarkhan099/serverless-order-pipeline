import {
  ConditionalCheckFailedException,
  DynamoDBClient,
  TransactionCanceledException,
  type AttributeValue,
} from "@aws-sdk/client-dynamodb";
import { DynamoDBDocumentClient, PutCommand, TransactWriteCommand, UpdateCommand } from "@aws-sdk/lib-dynamodb";
import type { Inventory, ReservationOutcome, StockReservation } from "../../application/ports.js";
import type { InventoryTables } from "../config.js";

type ReservationItem = StockReservation & { createdAt: string };

export function createDocumentClient(endpoint?: string): DynamoDBDocumentClient {
  return DynamoDBDocumentClient.from(new DynamoDBClient({ endpoint }));
}

/**
 * The reservation row and the stock decrement commit in one transaction, conditioned on the order id being new.
 * That condition, not the message broker, is what makes a redelivered event harmless: a repeat reads back the
 * outcome the first delivery recorded.
 */
export class DynamoInventory implements Inventory {
  constructor(
    private readonly client: DynamoDBDocumentClient,
    private readonly tables: InventoryTables,
    private readonly now: () => Date = () => new Date(),
  ) {}

  async reserve({ orderId, sku, qty }: StockReservation): Promise<ReservationOutcome> {
    const reservation: ReservationItem = { orderId, sku, qty, createdAt: this.now().toISOString() };
    try {
      await this.client.send(
        new TransactWriteCommand({
          TransactItems: [
            {
              Put: {
                TableName: this.tables.reservations,
                Item: { ...reservation, status: "reserved" },
                ConditionExpression: "attribute_not_exists(orderId)",
                ReturnValuesOnConditionCheckFailure: "ALL_OLD",
              },
            },
            {
              Update: {
                TableName: this.tables.stock,
                Key: { sku },
                UpdateExpression: "SET available = available - :qty",
                ConditionExpression: "available >= :qty",
                ExpressionAttributeValues: { ":qty": qty },
              },
            },
          ],
        }),
      );
      return "reserved";
    } catch (error) {
      if (!(error instanceof TransactionCanceledException)) throw error;
      const [reservationCheck, stockCheck] = error.CancellationReasons ?? [];
      if (reservationCheck?.Code === "ConditionalCheckFailed") return recordedOutcome(reservationCheck.Item);
      if (stockCheck?.Code !== "ConditionalCheckFailed") throw error;
      return this.reject(reservation);
    }
  }

  /** Adds stock and returns the new level. An unknown sku starts from zero. */
  async restock(sku: string, qty: number): Promise<number> {
    const { Attributes } = await this.client.send(
      new UpdateCommand({
        TableName: this.tables.stock,
        Key: { sku },
        UpdateExpression: "ADD available :qty",
        ExpressionAttributeValues: { ":qty": qty },
        ReturnValues: "UPDATED_NEW",
      }),
    );
    return Number(Attributes?.available);
  }

  // Recording the rejection keeps a redelivery from reserving stock that arrived after the order was turned down.
  private async reject(reservation: ReservationItem): Promise<ReservationOutcome> {
    try {
      await this.client.send(
        new PutCommand({
          TableName: this.tables.reservations,
          Item: { ...reservation, status: "rejected" },
          ConditionExpression: "attribute_not_exists(orderId)",
          ReturnValuesOnConditionCheckFailure: "ALL_OLD",
        }),
      );
      return "out_of_stock";
    } catch (error) {
      if (error instanceof ConditionalCheckFailedException) return recordedOutcome(error.Item);
      throw error;
    }
  }
}

// Errors carry the stored item in DynamoDB's attribute format: the document client converts responses, not errors.
function recordedOutcome(item: Record<string, AttributeValue> | undefined): ReservationOutcome {
  switch (item?.status?.S) {
    case "reserved":
      return "reserved";
    case "rejected":
      return "out_of_stock";
    default:
      throw new Error("the existing reservation has no recognised status");
  }
}
