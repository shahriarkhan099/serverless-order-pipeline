import assert from "node:assert/strict";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { after, before, describe, test } from "node:test";
import { exportJWK, generateKeyPair, SignJWT, type GenerateKeyPairResult } from "jose";
import { InvalidTokenError, type TokenVerifier } from "../../../src/application/ports.js";
import { remoteKeys, tokenVerifier } from "../../../src/infrastructure/auth/token-verifier.js";
import { audience, createTestIdentity, issuer, type TestIdentity } from "../../support/auth.js";

let identity: TestIdentity;

before(async () => {
  identity = await createTestIdentity();
});

async function rejectsAsInvalid(verify: TokenVerifier, token: string, reason: RegExp): Promise<void> {
  await assert.rejects(
    verify(token),
    (error: unknown) => error instanceof InvalidTokenError && reason.test(error.message),
  );
}

async function signedElsewhere(header: { alg: string; kid?: string }): Promise<string> {
  const { privateKey } = await generateKeyPair("ES256");
  const key = header.alg === "HS256" ? new TextEncoder().encode("a-shared-secret-of-at-least-32-bytes") : privateKey;
  return new SignJWT({ iss: issuer, aud: audience, sub: "customer-1" })
    .setProtectedHeader(header)
    .setExpirationTime("5m")
    .sign(key);
}

describe("tokenVerifier", () => {
  test("identifies the caller by the token subject", async () => {
    assert.deepEqual(await identity.verifyToken(await identity.tokenFor("customer-1")), { id: "customer-1" });
  });

  test("rejects tokens from another issuer or for another audience", async () => {
    const { verifyToken, issue } = identity;
    await rejectsAsInvalid(verifyToken, await issue({ subject: "c", issuer: "https://evil.test" }), /"iss"/);
    await rejectsAsInvalid(verifyToken, await issue({ subject: "c", audience: "billing-api" }), /"aud"/);
  });

  test("rejects tokens that have expired, never expire or name no subject", async () => {
    const { verifyToken, issue } = identity;
    await rejectsAsInvalid(verifyToken, await issue({ subject: "c", expiresIn: "-1m" }), /"exp"/);
    await rejectsAsInvalid(verifyToken, await issue({ subject: "c", expiresIn: null }), /"exp"/);
    await rejectsAsInvalid(verifyToken, await issue(), /no subject/);
  });

  test("rejects tokens signed with a shared secret, a forged key or a key it does not know", async () => {
    const { verifyToken } = identity;
    await rejectsAsInvalid(verifyToken, await signedElsewhere({ alg: "HS256" }), /"alg"/);
    await rejectsAsInvalid(verifyToken, await signedElsewhere({ alg: "ES256", kid: "test-key" }), /signature/);
    await rejectsAsInvalid(
      verifyToken,
      await signedElsewhere({ alg: "ES256", kid: "rotated-key" }),
      /no applicable key/,
    );
    await rejectsAsInvalid(verifyToken, "not.a.token", /JWS|JWT/);
  });

  test("lets a failure to read the key set through, because the token is not at fault", async () => {
    const unreachable = tokenVerifier({ issuer, audience }, () => Promise.reject(new TypeError("fetch failed")));

    await assert.rejects(unreachable(await identity.tokenFor("c")), TypeError);
  });
});

describe("remoteKeys", () => {
  let server: Server;
  let keys: GenerateKeyPairResult;

  before(async () => {
    keys = await generateKeyPair("RS256");
    const jwks = { keys: [{ ...(await exportJWK(keys.publicKey)), kid: "rsa-key", alg: "RS256", use: "sig" }] };
    server = createServer((_req, res) => {
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify(jwks));
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  });
  after(() => new Promise<void>((resolve) => server.close(() => resolve())));

  test("verifies tokens against the key set the identity provider publishes", async () => {
    const { port } = server.address() as AddressInfo;
    const verify = tokenVerifier({ issuer, audience }, remoteKeys(`http://127.0.0.1:${port}/jwks`));
    const token = await new SignJWT({})
      .setProtectedHeader({ alg: "RS256", kid: "rsa-key" })
      .setIssuer(issuer)
      .setAudience(audience)
      .setSubject("customer-7")
      .setExpirationTime("5m")
      .sign(keys.privateKey);

    assert.deepEqual(await verify(token), { id: "customer-7" });
  });
});
