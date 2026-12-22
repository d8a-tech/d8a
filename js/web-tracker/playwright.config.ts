import { defineConfig } from "@playwright/test";

const PORT = 8096;

// `npm run test:e2e` builds first, so the tests always run the current source.
export default defineConfig({
  testDir: "test/browser",
  fullyParallel: true,
  workers: process.env.CI ? 2 : 4,
  // No retries: a hit that is sometimes wrong must surface.
  retries: 0,
  reporter: "list",
  use: { baseURL: `http://127.0.0.1:${PORT}` },
  webServer: {
    command: "node test/browser/server.mjs",
    env: { PORT: String(PORT) },
    url: `http://127.0.0.1:${PORT}/blank`,
    // A server left running would serve an old build.
    reuseExistingServer: false,
  },
  projects: [
    { name: "chromium", use: { browserName: "chromium" } },
    { name: "firefox", use: { browserName: "firefox" } },
    { name: "webkit", use: { browserName: "webkit" } },
  ],
});
