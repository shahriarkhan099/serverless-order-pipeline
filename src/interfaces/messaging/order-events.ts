import { z } from "zod";
import { ORDER_PLACED, type OrderEventData } from "../../domain/order-events.js";
import { cloudEventSchema } from "../../shared/cloud-event.js";

const orderEventData = z.object({
  orderId: z.uuid(),
  customerId: z.string().min(1),
  sku: z.string().min(1),
  qty: z.int32().positive(),
}) satisfies z.ZodType<OrderEventData>;

const orderPlacedSchema = cloudEventSchema(ORDER_PLACED, orderEventData);

export type OrderPlaced = z.infer<typeof orderPlacedSchema>;

export type OrderEventMessage =
  | { kind: "order.placed"; event: OrderPlaced }
  | { kind: "ignored"; type: string }
  | { kind: "malformed"; reason: string };

/** Settlements and any other event types share the orders stream, so they are ignored rather than treated as errors. */
export function readOrderEvent(raw: string): OrderEventMessage {
  let value: unknown;
  try {
    value = JSON.parse(raw);
  } catch {
    return { kind: "malformed", reason: "body is not valid JSON" };
  }

  const type = typeof value === "object" && value !== null && "type" in value ? value.type : undefined;
  if (typeof type !== "string") return { kind: "malformed", reason: "type is missing" };
  if (type !== ORDER_PLACED) return { kind: "ignored", type };

  const parsed = orderPlacedSchema.safeParse(value);
  if (parsed.success) return { kind: "order.placed", event: parsed.data };
  return { kind: "malformed", reason: z.prettifyError(parsed.error) };
}
