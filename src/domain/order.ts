import { z } from "zod";

export type NewOrder = {
  customerId: string;
  sku: string;
  qty: number;
};

export type OrderStatus = "pending" | "confirmed" | "rejected";

export type RejectionReason = "out_of_stock";

export type Order = NewOrder & {
  id: string;
  status: OrderStatus;
  rejectionReason: RejectionReason | null;
  createdAt: Date;
  settledAt: Date | null;
};

/** How a pending order ends. An order settles once; it never moves on from confirmed or rejected. */
export type Settlement = { status: "confirmed" } | { status: "rejected"; reason: RejectionReason };

export type ValidationIssue = { path: string[]; message: string };

export class InvalidOrderError extends Error {
  override readonly name = "InvalidOrderError";

  constructor(readonly issues: ValidationIssue[]) {
    super(issues.map((issue) => `${issue.path.join(".") || "order"}: ${issue.message}`).join("; "));
  }
}

const orderLineSchema = z.object({
  sku: z.string().trim().min(1).max(80),
  qty: z.int32().positive(),
});

/** Validates what the customer asked for. Who the customer is comes from their credentials, never from the request. */
export function parseNewOrder(customerId: string, input: unknown): NewOrder {
  const result = orderLineSchema.safeParse(input);
  if (result.success) return { customerId, ...result.data };
  throw new InvalidOrderError(
    result.error.issues.map((issue) => ({ path: issue.path.map(String), message: issue.message })),
  );
}
