import assert from "node:assert/strict";
import { describe, test } from "node:test";
import express from "express";
import { pinoHttp } from "pino-http";
import { authenticate, callerOf } from "../../../src/interfaces/http/authenticate.js";
import { errorHandler } from "../../../src/interfaces/http/errors.js";
import { listen } from "../../support/http.js";
import { silentLogger } from "../../support/logger.js";

describe("authenticate", () => {
  test("passes the bearer token to the verifier and exposes the caller to later routes", async () => {
    const tokens: string[] = [];
    const app = express();
    app.use(pinoHttp({ logger: silentLogger }));
    app.get("/open", (req, res) => {
      res.json(callerOf(req));
    });
    app.use(
      authenticate((token) => {
        tokens.push(token);
        return Promise.resolve({ id: "customer-1" });
      }),
    );
    app.get("/me", (req, res) => {
      res.json(callerOf(req));
    });
    app.use(errorHandler);
    const server = await listen(app);

    try {
      const me = await fetch(`${server.url}/me`, { headers: { authorization: "bearer  abc.def-ghi_jkl~m+n/o==" } });
      assert.deepEqual([me.status, await me.json()], [200, { id: "customer-1" }]);
      assert.deepEqual(tokens, ["abc.def-ghi_jkl~m+n/o=="]);

      const open = await fetch(`${server.url}/open`, { headers: { authorization: "Bearer abc" } });
      assert.equal(open.status, 500);
    } finally {
      await server.close();
    }
  });
});
