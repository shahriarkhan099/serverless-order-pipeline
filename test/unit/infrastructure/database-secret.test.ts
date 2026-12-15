import assert from "node:assert/strict";
import { describe, test } from "node:test";
import type { GetSecretValueCommand } from "@aws-sdk/client-secrets-manager";
import { ConfigError } from "../../../src/infrastructure/config.js";
import { resolveDatabaseUrl, type SecretReader } from "../../../src/infrastructure/database-secret.js";

const secretArn = "arn:aws:secretsmanager:eu-west-1:123456789012:secret:orders-db-AbCdEf";
const url = "postgresql://reservation:s3cret@db.internal:5432/orders";

function secretReader(secretString: string | undefined, requested: string[] = []): SecretReader {
  return {
    send: (command: GetSecretValueCommand) => {
      requested.push(command.input.SecretId ?? "");
      return Promise.resolve({ $metadata: {}, SecretString: secretString });
    },
  };
}

const unused: SecretReader = { send: () => assert.fail("Secrets Manager must not be called") };

describe("resolveDatabaseUrl", () => {
  test("reads the connection string from the secret named by DATABASE_SECRET_ARN", async () => {
    const requested: string[] = [];

    const env = await resolveDatabaseUrl(
      { DATABASE_SECRET_ARN: secretArn, LOG_LEVEL: "warn" },
      secretReader(JSON.stringify({ url }), requested),
    );

    assert.deepEqual(requested, [secretArn]);
    assert.deepEqual(env, { DATABASE_SECRET_ARN: secretArn, LOG_LEVEL: "warn", DATABASE_URL: url });
  });

  test("keeps an explicit DATABASE_URL without calling Secrets Manager", async () => {
    const env = { DATABASE_URL: url, DATABASE_SECRET_ARN: secretArn };

    assert.equal(await resolveDatabaseUrl(env, unused), env);
  });

  test("leaves the environment alone when no secret is configured", async () => {
    const env = { DATABASE_SECRET_ARN: "", LOG_LEVEL: "info" };

    assert.equal(await resolveDatabaseUrl(env, unused), env);
  });

  for (const [label, secretString] of [
    ["a binary secret", undefined],
    ["plain text", "s3cret-not-json"],
    ["JSON without a url", JSON.stringify({ password: "s3cret" })],
    ["a url that is not postgres", JSON.stringify({ url: "mysql://root:s3cret@db.internal/orders" })],
  ] as const) {
    test(`rejects ${label} without repeating the secret`, async () => {
      const error = await resolveDatabaseUrl({ DATABASE_SECRET_ARN: secretArn }, secretReader(secretString)).then(
        () => assert.fail("expected a ConfigError"),
        (reason: unknown) => reason,
      );

      assert.ok(error instanceof ConfigError);
      assert.match(error.message, /DATABASE_SECRET_ARN/);
      assert.doesNotMatch(error.message, /s3cret/);
    });
  }
});
