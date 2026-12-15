import { createRemoteJWKSet, errors, jwtVerify, type JWTVerifyGetKey } from "jose";
import { InvalidTokenError, type TokenVerifier } from "../../application/ports.js";
import type { AuthConfig } from "../config.js";

const TOKEN_FAULTS = [
  errors.JWTExpired,
  errors.JWTClaimValidationFailed,
  errors.JWTInvalid,
  errors.JWSInvalid,
  errors.JWSSignatureVerificationFailed,
  errors.JOSEAlgNotAllowed,
  errors.JOSENotSupported,
  errors.JWKSNoMatchingKey,
  errors.JWKSMultipleMatchingKeys,
];

/**
 * Accepts only asymmetrically signed, expiring tokens from the configured issuer for this API's audience.
 * The subject identifies the customer, so a caller can never act for anyone else.
 */
export function tokenVerifier({ issuer, audience }: Omit<AuthConfig, "jwksUrl">, keys: JWTVerifyGetKey): TokenVerifier {
  return async (token) => {
    try {
      const { payload } = await jwtVerify(token, keys, {
        issuer,
        audience,
        algorithms: ["RS256", "ES256"],
        requiredClaims: ["exp"],
        clockTolerance: 5,
      });
      if (!payload.sub) throw new InvalidTokenError("token has no subject");
      return { id: payload.sub };
    } catch (error) {
      if (isTokenFault(error)) throw new InvalidTokenError(error.message);
      throw error;
    }
  };
}

/** Fetched on first use and cached. A token signed with an unknown key triggers a refetch, so key rotation needs no restart. */
export function remoteKeys(jwksUrl: string): JWTVerifyGetKey {
  return createRemoteJWKSet(new URL(jwksUrl));
}

function isTokenFault(error: unknown): error is Error {
  return TOKEN_FAULTS.some((fault) => error instanceof fault);
}
