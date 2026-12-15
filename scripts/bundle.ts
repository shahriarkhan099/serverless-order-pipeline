import { rm } from "node:fs/promises";
import { build } from "esbuild";

await rm("dist", { recursive: true, force: true });

// One entry file per process, sharing chunks. The Kafka client loads a native binding, so it stays in node_modules.
await build({
  entryPoints: ["src/bin/*.ts"],
  outbase: "src",
  outdir: "dist",
  outExtension: { ".js": ".mjs" },
  chunkNames: "chunks/[name]-[hash]",
  bundle: true,
  splitting: true,
  platform: "node",
  target: "node24",
  format: "esm",
  sourcemap: true,
  sourcesContent: false,
  external: ["@confluentinc/kafka-javascript"],
  // Bundled CommonJS dependencies still call require.
  banner: { js: "import { createRequire } from 'node:module'; const require = createRequire(import.meta.url);" },
  logLevel: "warning",
});
