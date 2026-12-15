import { existsSync } from "node:fs";
import { resolve } from "node:path";
import { defineConfig } from "prisma/config";

if (existsSync(".env")) process.loadEnvFile();

// The services read sslmode=verify-full the way libpq does. Prisma's migration engine would quietly treat it as
// "prefer", so it gets the equivalent in its own terms: TLS required, certificate checked.
function migrationUrl(url: string | undefined): string | undefined {
  if (!url) return url;
  const parsed = new URL(url);
  if (parsed.searchParams.get("sslmode") !== "verify-full") return url;
  parsed.searchParams.set("sslmode", "require");
  parsed.searchParams.set("sslaccept", "strict");
  const ca = process.env.DATABASE_CA_FILE;
  if (ca) parsed.searchParams.set("sslcert", resolve(ca));
  return parsed.toString();
}

export default defineConfig({
  schema: "prisma/schema.prisma",
  migrations: { path: "prisma/migrations" },
  datasource: { url: migrationUrl(process.env.DATABASE_URL) },
});
