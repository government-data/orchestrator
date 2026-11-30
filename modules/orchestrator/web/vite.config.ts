import { defineConfig } from "vitest/config";
import solid from "vite-plugin-solid";

// Served by the orchestrator's server under its web route (decision 0011,
// step 17): every built file under /orchestrator/assets/.
export default defineConfig({
  base: "/orchestrator/",
  plugins: [solid()],
  build: { outDir: "dist", sourcemap: false },
  server: {
    port: 5174,
    // In development, the API and the sign-in of a running server.
    proxy: {
      "/orchestrator/api": process.env.ORCHESTRATOR_URL ?? "http://localhost:8080",
      "/orchestrator/auth/config": process.env.ORCHESTRATOR_URL ?? "http://localhost:8080",
      "/orchestrator/auth/token": process.env.ORCHESTRATOR_URL ?? "http://localhost:8080",
    },
  },
  test: { environment: "node", include: ["src/**/*.test.ts"] },
});
