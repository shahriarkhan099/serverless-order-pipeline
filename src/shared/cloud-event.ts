import { z } from "zod";

export const CLOUD_EVENT_CONTENT_TYPE = "application/cloudevents+json";

/** CloudEvents 1.0 structured JSON. `source` and `id` together identify an event, so consumers deduplicate on them. */
export type CloudEvent<T> = {
  specversion: "1.0";
  id: string;
  source: string;
  type: string;
  subject?: string;
  time: string;
  datacontenttype: "application/json";
  data: T;
  /** Distributed tracing extension: the W3C trace context of whatever produced the event. */
  traceparent?: string;
  tracestate?: string;
};

export function cloudEventSchema<Type extends string, Data extends z.ZodType>(type: Type, data: Data) {
  return z.object({
    specversion: z.literal("1.0"),
    id: z.string().min(1),
    source: z.string().min(1),
    type: z.literal(type),
    subject: z.string().optional(),
    time: z.iso.datetime({ offset: true }).optional(),
    data,
    traceparent: z.string().optional(),
    tracestate: z.string().optional(),
  });
}
