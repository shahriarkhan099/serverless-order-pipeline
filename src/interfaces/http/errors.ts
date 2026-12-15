import type { ErrorRequestHandler, Request, RequestHandler } from "express";
import type { z } from "zod";
import { IdempotencyKeyReusedError } from "../../application/orders.js";
import { InvalidTokenError } from "../../application/ports.js";
import { InvalidOrderError } from "../../domain/order.js";
import { MissingTokenError } from "./authenticate.js";
import { jsonPointer, sendProblem, type InvalidField, type ProblemMembers } from "./problem.js";

export class RequestValidationError extends Error {
  override readonly name = "RequestValidationError";

  constructor(readonly errors: InvalidField[]) {
    super("request validation failed");
  }
}

export function parseHeader<T extends z.ZodType>(schema: T, req: Request, header: string): z.infer<T> {
  const result = schema.safeParse(req.get(header));
  if (result.success) return result.data;
  throw new RequestValidationError(result.error.issues.map((issue) => ({ detail: issue.message, header })));
}

export const notFound: RequestHandler = (_req, res) => {
  sendProblem(res, 404);
};

export const errorHandler: ErrorRequestHandler = (error: unknown, req, res, next) => {
  if (res.headersSent) {
    next(error);
    return;
  }
  const problem = problemFor(error);
  if (!problem) {
    req.log.error({ err: error }, "request failed");
    sendProblem(res, 500);
    return;
  }
  if (error instanceof InvalidTokenError) req.log.info({ reason: error.message }, "rejected bearer token");
  const { status, challenge, ...members } = problem;
  if (challenge) res.set("WWW-Authenticate", challenge);
  sendProblem(res, status, members);
};

type Problem = ProblemMembers & { status: number; challenge?: string };

const INVALID_FIELDS = "One or more fields are invalid.";

function problemFor(error: unknown): Problem | undefined {
  if (error instanceof InvalidOrderError) {
    const errors = error.issues.map(({ path, message }) => ({ detail: message, pointer: jsonPointer(path) }));
    return { status: 400, detail: INVALID_FIELDS, errors };
  }
  if (error instanceof RequestValidationError) return { status: 400, detail: INVALID_FIELDS, errors: error.errors };
  if (error instanceof MissingTokenError) {
    return { status: 401, detail: "A bearer token is required.", challenge: "Bearer" };
  }
  if (error instanceof InvalidTokenError) {
    return {
      status: 401,
      detail: "The bearer token is invalid or has expired.",
      challenge: 'Bearer error="invalid_token"',
    };
  }
  if (error instanceof IdempotencyKeyReusedError) {
    return { status: 422, detail: "This Idempotency-Key was already used for a different order." };
  }
  const status = clientErrorStatus(error);
  return status ? { status } : undefined;
}

/** body-parser and other http-errors carry a 4xx `status` that is safe to expose. */
function clientErrorStatus(error: unknown): number | undefined {
  if (typeof error !== "object" || error === null || !("status" in error)) return undefined;
  const { status } = error;
  return typeof status === "number" && status >= 400 && status < 500 ? status : undefined;
}
