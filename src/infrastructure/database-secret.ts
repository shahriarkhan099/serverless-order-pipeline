import { GetSecretValueCommand, type GetSecretValueCommandOutput } from "@aws-sdk/client-secrets-manager";
import { z } from "zod";
import { ConfigError } from "./config.js";

export type SecretReader = { send(command: GetSecretValueCommand): Promise<GetSecretValueCommandOutput> };

const databaseSecret = z.object({ url: z.url({ protocol: /^postgres(ql)?$/ }) });

/**
 * Fills DATABASE_URL from the secret named by DATABASE_SECRET_ARN. The function configuration then holds only the
 * ARN, and a rotated secret reaches every new execution environment without a redeploy.
 */
export async function resolveDatabaseUrl(env: NodeJS.ProcessEnv, secrets: SecretReader): Promise<NodeJS.ProcessEnv> {
  const secretId = env.DATABASE_SECRET_ARN;
  if (env.DATABASE_URL || !secretId) return env;

  const { SecretString } = await secrets.send(new GetSecretValueCommand({ SecretId: secretId }));
  const url = readUrl(SecretString);
  if (!url) {
    throw new ConfigError(`DATABASE_SECRET_ARN must name a JSON secret with a postgres connection string under "url"`);
  }
  return { ...env, DATABASE_URL: url };
}

// JSON.parse quotes the input in its error message, so the secret must never reach an error or a log.
function readUrl(secretString: string | undefined): string | undefined {
  try {
    const secret = databaseSecret.safeParse(JSON.parse(secretString ?? ""));
    return secret.success ? secret.data.url : undefined;
  } catch {
    return undefined;
  }
}
