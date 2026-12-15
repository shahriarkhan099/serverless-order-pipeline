import { createLocalJWKSet, exportJWK, generateKeyPair, SignJWT, type JSONWebKeySet } from "jose";
import type { TokenVerifier } from "../../src/application/ports.js";
import { tokenVerifier } from "../../src/infrastructure/auth/token-verifier.js";

export const issuer = "https://identity.test";
export const audience = "order-api";

/** `expiresIn: null` issues a token without an expiry. */
export type TokenClaims = { issuer?: string; audience?: string; subject?: string; expiresIn?: string | null };

export type TestIdentity = {
  jwks: JSONWebKeySet;
  verifyToken: TokenVerifier;
  issue: (claims?: TokenClaims) => Promise<string>;
  tokenFor: (subject: string) => Promise<string>;
};

/** An in-process identity provider: one signing key, its public key set and a verifier that trusts it. */
export async function createTestIdentity(): Promise<TestIdentity> {
  const { publicKey, privateKey } = await generateKeyPair("ES256");
  const jwks = { keys: [{ ...(await exportJWK(publicKey)), kid: "test-key", alg: "ES256", use: "sig" }] };

  const issue = (claims: TokenClaims = {}) => {
    const token = new SignJWT({})
      .setProtectedHeader({ alg: "ES256", kid: "test-key" })
      .setIssuer(claims.issuer ?? issuer)
      .setAudience(claims.audience ?? audience)
      .setIssuedAt();
    if (claims.expiresIn !== null) token.setExpirationTime(claims.expiresIn ?? "5m");
    if (claims.subject) token.setSubject(claims.subject);
    return token.sign(privateKey);
  };

  return {
    jwks,
    verifyToken: tokenVerifier({ issuer, audience }, createLocalJWKSet(jwks)),
    issue,
    tokenFor: (subject) => issue({ subject }),
  };
}

export function bearer(token: string): Record<string, string> {
  return { authorization: `Bearer ${token}` };
}
