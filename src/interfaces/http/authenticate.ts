import type { Request, RequestHandler } from "express";
import type { Caller, TokenVerifier } from "../../application/ports.js";

export class MissingTokenError extends Error {
  override readonly name = "MissingTokenError";

  constructor() {
    super("a bearer token is required");
  }
}

// RFC 6750 b64token.
const BEARER = /^Bearer +([\w.~+/-]+=*)$/i;
const callers = new WeakMap<Request, Caller>();

/** Requires a valid bearer token on every route mounted after it. */
export function authenticate(verify: TokenVerifier): RequestHandler {
  return async (req, _res, next) => {
    const token = BEARER.exec(req.get("authorization") ?? "")?.[1];
    if (!token) throw new MissingTokenError();
    callers.set(req, await verify(token));
    next();
  };
}

export function callerOf(req: Request): Caller {
  const caller = callers.get(req);
  if (!caller) throw new Error("callerOf is only available on routes mounted after authenticate");
  return caller;
}
