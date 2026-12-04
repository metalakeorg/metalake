import { fileURLToPath } from "node:url";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import license from "rollup-plugin-license";
import { defineConfig } from "vitest/config";

// dev: /api proxies to `metalake ui --no-browser` at METALAKE_UI_URL
const api = new URL(process.env.METALAKE_UI_URL ?? "http://127.0.0.1:19100").origin;

// permissive licenses only; anything else fails the build
const ALLOWED = "(MIT OR Apache-2.0 OR BSD-2-Clause OR BSD-3-Clause OR ISC OR 0BSD)";

export default defineConfig({
  plugins: [
    react(),
    tailwindcss(),
    // third-party notices served at /licenses.txt and shipped in the wheel (ADR 0007 §5.2)
    license({
      thirdParty: {
        includePrivate: false,
        allow: { test: ALLOWED, failOnUnlicensed: true, failOnViolation: true },
        output: { file: fileURLToPath(new URL("dist/licenses.txt", import.meta.url)) },
      },
    }),
  ],
  build: {
    // hashed names: cacheable forever (ADR 0007 §4.3)
    assetsDir: "assets",
    target: "es2023",
    sourcemap: false,
  },
  server: {
    host: "127.0.0.1",
    proxy: {
      "/api": {
        target: api,
        // the UI refuses foreign Host and Origin (ADR 0007 §4.2): proxy as the page
        changeOrigin: true,
        configure: (proxy) => {
          proxy.on("proxyReq", (request) => {
            if (request.getHeader("origin")) request.setHeader("origin", api);
          });
        },
      },
      // ADR 0008 §5: Jupyter compares origin with host
      "/jupyter": {
        target: api,
        ws: true,
        changeOrigin: true,
        configure: (proxy) => {
          proxy.on("proxyReq", (request) => {
            if (request.getHeader("origin")) request.setHeader("origin", api);
          });
          proxy.on("proxyReqWs", (request) => {
            if (request.getHeader("origin")) request.setHeader("origin", api);
          });
        },
      },
    },
  },
  test: {
    environment: "jsdom",
    include: ["src/**/*.test.{ts,tsx}"],
    setupFiles: ["src/test/setup.ts"],
  },
});
