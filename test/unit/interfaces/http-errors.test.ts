import assert from "node:assert/strict";
import { describe, test } from "node:test";
import type { NextFunction, Request, Response } from "express";
import { errorHandler } from "../../../src/interfaces/http/errors.js";
import { jsonPointer } from "../../../src/interfaces/http/problem.js";

function recordingResponse() {
  const sent: { status: number; type: string; body: unknown }[] = [];
  let status = 200;
  let type = "";
  const res = {
    headersSent: false,
    status(code: number) {
      status = code;
      return res;
    },
    type(value: string) {
      type = value;
      return res;
    },
    json(body: unknown) {
      sent.push({ status, type, body });
      return res;
    },
  };
  return { res: res as unknown as Response, sent };
}

describe("errorHandler", () => {
  test("hands off to Express once the response has started", () => {
    const forwarded: unknown[] = [];
    const error = new Error("stream broke");

    void errorHandler(
      error,
      {} as unknown as Request,
      { headersSent: true } as unknown as Response,
      ((value: unknown) => forwarded.push(value)) as NextFunction,
    );

    assert.deepEqual(forwarded, [error]);
  });

  test("answers with problem details, exposing client error statuses and hiding server ones", () => {
    const { res, sent } = recordingResponse();
    const req = { log: { error: () => undefined } } as unknown as Request;

    for (const error of [{ status: 413 }, { status: 503 }, { status: "400" }]) {
      void errorHandler(error, req, res, (() => undefined) as NextFunction);
    }

    assert.deepEqual(sent, [
      {
        status: 413,
        type: "application/problem+json",
        body: { type: "about:blank", title: "Payload Too Large", status: 413 },
      },
      {
        status: 500,
        type: "application/problem+json",
        body: { type: "about:blank", title: "Internal Server Error", status: 500 },
      },
      {
        status: 500,
        type: "application/problem+json",
        body: { type: "about:blank", title: "Internal Server Error", status: 500 },
      },
    ]);
  });
});

describe("jsonPointer", () => {
  test("escapes segments the way RFC 6901 and URI fragments require", () => {
    assert.equal(jsonPointer([]), "#");
    assert.equal(jsonPointer(["qty"]), "#/qty");
    assert.equal(jsonPointer(["a/b", "m~n", "x y"]), "#/a~1b/m~0n/x%20y");
  });
});
