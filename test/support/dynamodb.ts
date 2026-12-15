import { randomUUID } from "node:crypto";
import { CreateTableCommand, DeleteTableCommand, DynamoDBClient } from "@aws-sdk/client-dynamodb";
import type { InventoryTables } from "../../src/infrastructure/config.js";
import { requireEnv } from "./database.js";

export type TestTables = {
  endpoint: string;
  tables: InventoryTables;
  drop: () => Promise<void>;
};

/** Each suite gets its own tables in DynamoDB Local, so runs never see each other's stock. */
export async function createTestTables(): Promise<TestTables> {
  const endpoint = requireEnv("DYNAMODB_ENDPOINT");
  const client = new DynamoDBClient({ endpoint });
  const suffix = randomUUID().slice(0, 8);
  const tables = { stock: `stock-${suffix}`, reservations: `reservations-${suffix}` };

  await Promise.all([createTable(client, tables.stock, "sku"), createTable(client, tables.reservations, "orderId")]);

  return {
    endpoint,
    tables,
    drop: async () => {
      await Promise.all(Object.values(tables).map((TableName) => client.send(new DeleteTableCommand({ TableName }))));
      client.destroy();
    },
  };
}

async function createTable(client: DynamoDBClient, TableName: string, key: string): Promise<void> {
  await client.send(
    new CreateTableCommand({
      TableName,
      AttributeDefinitions: [{ AttributeName: key, AttributeType: "S" }],
      KeySchema: [{ AttributeName: key, KeyType: "HASH" }],
      BillingMode: "PAY_PER_REQUEST",
    }),
  );
}
