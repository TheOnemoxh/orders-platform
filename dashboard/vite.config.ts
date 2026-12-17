import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// In development the API is proxied to the compose stack; in production nginx does it.
const service = (port: number) => ({
  target: `http://localhost:${port}`,
  changeOrigin: true,
  rewrite: (path: string) => path.replace(/^\/api\/[a-z]+/, ""),
});

export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      "/api/orders": service(8001),
      "/api/inventory": service(8002),
      "/api/payment": service(8003),
      "/api/shipping": service(8004),
      "/api/notification": service(8005),
    },
  },
});
