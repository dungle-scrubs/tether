import { fileURLToPath } from "node:url";
import { defineConfig } from "vitest/config";

/** Run generated histories only through oracle-gaps, separately from ordinary tests. */
export default defineConfig({
  // Keep the worker and the claim loop on the same execution error class.
  resolve: {
    alias: {
      "@dungle-scrubs/tether-protocol": fileURLToPath(
        new URL("./packages/protocol/src/index.ts", import.meta.url),
      ),
      "@dungle-scrubs/tether-client": fileURLToPath(
        new URL("./packages/client/src/index.ts", import.meta.url),
      ),
    },
  },
  test: { include: ["{apps,packages}/*/test/**/*.oracle.ts"] },
});
