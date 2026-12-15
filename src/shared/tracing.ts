import {
  context,
  propagation,
  ROOT_CONTEXT,
  SpanKind,
  SpanStatusCode,
  trace,
  type Context,
  type SpanOptions,
} from "@opentelemetry/api";

export const tracer = trace.getTracer("order-pipeline");

/** W3C trace context, as the CloudEvents distributed tracing extension carries it. */
export type TraceContext = { traceparent?: string | null | undefined; tracestate?: string | null | undefined };

export type MessagingChannel = { system: string; destination: string };

/** The active trace, stored with an outbox row so its event continues the trace that produced it. */
export function currentTraceContext(): { traceparent: string | null; tracestate: string | null } {
  const carrier: Record<string, string> = {};
  propagation.inject(context.active(), carrier);
  return { traceparent: carrier.traceparent ?? null, tracestate: carrier.tracestate ?? null };
}

/** One span covers the whole batch. A span has a single parent, so it links to the trace of every event instead. */
export function traceSend<T>(
  channel: MessagingChannel,
  events: readonly TraceContext[],
  send: () => Promise<T>,
): Promise<T> {
  const links = events.flatMap((event) => {
    const linked = trace.getSpanContext(contextOf(event));
    return linked ? [{ context: linked }] : [];
  });
  const attributes = { ...messaging(channel, "send"), "messaging.batch.message_count": events.length };
  return inSpan(`send ${channel.destination}`, { kind: SpanKind.PRODUCER, links, attributes }, context.active(), send);
}

/** Continues the trace recorded on a consumed event, so handling it joins the request that produced it. */
export function traceProcess<T>(
  event: TraceContext & { id: string; source: string; type: string },
  channel: MessagingChannel,
  process: () => Promise<T>,
): Promise<T> {
  const attributes = {
    ...messaging(channel, "process"),
    "messaging.message.id": event.id,
    "cloudevents.event_id": event.id,
    "cloudevents.event_source": event.source,
    "cloudevents.event_type": event.type,
  };
  return inSpan(`process ${channel.destination}`, { kind: SpanKind.CONSUMER, attributes }, contextOf(event), process);
}

function contextOf({ traceparent, tracestate }: TraceContext): Context {
  return propagation.extract(ROOT_CONTEXT, { traceparent, tracestate });
}

function messaging({ system, destination }: MessagingChannel, operation: "send" | "process") {
  return {
    "messaging.system": system,
    "messaging.destination.name": destination,
    "messaging.operation.type": operation,
  };
}

function inSpan<T>(name: string, options: SpanOptions, parent: Context, work: () => Promise<T>): Promise<T> {
  return tracer.startActiveSpan(name, options, parent, async (span) => {
    try {
      return await work();
    } catch (error) {
      span.recordException(error instanceof Error ? error : String(error));
      span.setStatus({ code: SpanStatusCode.ERROR });
      throw error;
    } finally {
      span.end();
    }
  });
}
