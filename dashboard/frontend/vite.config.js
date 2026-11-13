import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// The browser only ever talks to this dev server; /api is proxied to the read-only API on 127.0.0.1.
// Set RETAILPULSE_API (e.g. http://127.0.0.1:8001) to point at an API started on another port.
const api = process.env.RETAILPULSE_API || "http://127.0.0.1:8000";

export default defineConfig({
  plugins: [react()],
  server: { host: "127.0.0.1", port: 5173, strictPort: true, proxy: { "/api": { target: api, changeOrigin: false } } },
  build: { chunkSizeWarningLimit: 900 },
});
