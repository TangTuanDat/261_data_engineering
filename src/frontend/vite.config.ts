import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// In dev, /api goes to the API container's published port; in Docker, nginx proxies it.
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: { "/api": "http://localhost:8000" },
  },
});
