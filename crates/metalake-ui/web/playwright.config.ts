import { defineConfig, devices } from "@playwright/test";

// E2E against the binary's server, never Vite (ADR 0007 §8); METALAKE_UI_COMMAND overrides.
const port = 4173;
export const TOKEN = "e2e0e2e0e2e0e2e0e2e0e2e0e2e0e2e0e2e0e2e0";
const command = process.env.METALAKE_UI_COMMAND ?? "../../../target/debug/metalake ui --no-browser";

export default defineConfig({
  testDir: "e2e",
  forbidOnly: !!process.env.CI,
  retries: 0,
  reporter: process.env.CI ? [["list"], ["github"]] : "list",
  use: {
    baseURL: `http://127.0.0.1:${port}`,
    trace: "retain-on-failure",
  },
  projects: [{ name: "chromium", use: { ...devices["Desktop Chrome"] } }],
  webServer: {
    command: `${command} --port ${port}`,
    url: `http://127.0.0.1:${port}/`,
    reuseExistingServer: false,
    stdout: "pipe",
    stderr: "pipe",
    timeout: 30_000,
    env: { METALAKE_UI_TOKEN: TOKEN, METALAKE_PYTHON: process.env.METALAKE_PYTHON ?? "" },
  },
});
