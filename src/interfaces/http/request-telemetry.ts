import { context, propagation, ROOT_CONTEXT, SpanKind, SpanStatusCode, trace } from "@opentelemetry/api";
import type { Request, RequestHandler } from "express";
import type { Metrics } from "../../application/ports.js";
import { tracer } from "../../shared/tracing.js";

/**
 * Times each request and traces it in a server span that continues the caller's trace when it sends one.
 * Metrics are labelled by route pattern rather than raw path, so ids never become metric dimensions.
 * A request the client abandons before the response is complete is recorded once, with `error.type: aborted`.
 */
export function requestTelemetry(metrics: Metrics): RequestHandler {
  return (req, res, next) => {
    const started = process.hrtime.bigint();
    const parent = propagation.extract(ROOT_CONTEXT, req.headers);
    const span = tracer.startSpan(
      req.method,
      { kind: SpanKind.SERVER, attributes: { "http.request.method": req.method, "url.path": req.path } },
      parent,
    );

    let recorded = false;
    const record = (aborted: boolean) => {
      if (recorded) return;
      recorded = true;
      const route = routeOf(req);
      const outcome: Record<string, string> = aborted
        ? { "error.type": "aborted" }
        : { "http.response.status_code": String(res.statusCode) };
      metrics.duration("http.server.request.duration", Number(process.hrtime.bigint() - started) / 1e9, {
        "http.request.method": req.method,
        "http.route": route ?? "unmatched",
        ...outcome,
      });
      if (route) span.updateName(`${req.method} ${route}`).setAttribute("http.route", route);
      if (aborted) span.setAttribute("error.type", "aborted");
      else span.setAttribute("http.response.status_code", res.statusCode);
      if (!aborted && res.statusCode >= 500) span.setStatus({ code: SpanStatusCode.ERROR });
      span.end();
    };
    res.once("finish", () => record(false));
    // Also emitted after finish, by which time the request is already recorded.
    res.once("close", () => record(true));

    context.with(trace.setSpan(parent, span), next);
  };
}

function routeOf(req: Request): string | undefined {
  const route: unknown = req.route;
  if (typeof route === "object" && route !== null && "path" in route && typeof route.path === "string") {
    return route.path;
  }
  return undefined;
}
