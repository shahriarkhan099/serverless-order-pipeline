import js from "@eslint/js";
import { defineConfig } from "eslint/config";
import tseslint from "typescript-eslint";

// Dependencies point inward: each layer lists the layers it must never import.
const boundaries = {
  domain: ["application", "infrastructure", "interfaces", "bootstrap", "bin", "shared"],
  application: ["infrastructure", "interfaces", "bootstrap", "bin"],
  shared: ["domain", "application", "infrastructure", "interfaces", "bootstrap", "bin"],
  infrastructure: ["interfaces", "bootstrap", "bin"],
  interfaces: ["infrastructure", "bootstrap", "bin"],
  bootstrap: ["interfaces", "bin"],
};

export default defineConfig(
  { ignores: ["dist", "coverage", "src/infrastructure/prisma/generated"] },
  js.configs.recommended,
  tseslint.configs.strictTypeChecked,
  tseslint.configs.stylisticTypeChecked,
  {
    languageOptions: {
      parserOptions: {
        projectService: { allowDefaultProject: ["eslint.config.js"] },
        tsconfigRootDir: import.meta.dirname,
      },
    },
    rules: {
      "@typescript-eslint/consistent-type-imports": ["error", { fixStyle: "inline-type-imports" }],
      "@typescript-eslint/restrict-template-expressions": ["error", { allowNumber: true }],
      "@typescript-eslint/no-confusing-void-expression": ["error", { ignoreArrowShorthand: true }],
      "@typescript-eslint/consistent-type-definitions": "off",
    },
  },
  {
    files: ["test/**/*.ts"],
    rules: {
      "@typescript-eslint/no-floating-promises": [
        "error",
        {
          allowForKnownSafeCalls: [
            { from: "package", package: "node:test", name: ["test", "describe", "it", "suite"] },
          ],
        },
      ],
      "@typescript-eslint/no-non-null-assertion": "off",
    },
  },
  ...Object.entries(boundaries).map(([layer, forbidden]) => ({
    files: [`src/${layer}/**/*.ts`],
    rules: {
      "no-restricted-imports": [
        "error",
        {
          patterns: forbidden.map((other) => ({
            regex: `(^|/)${other}/`,
            message: `${layer} must not depend on ${other}.`,
          })),
        },
      ],
    },
  })),
);
