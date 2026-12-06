import fs from 'node:fs';
import path from 'node:path';
import { gzipSync } from 'node:zlib';
import { defineConfig, type Plugin } from 'vite';
import react from '@vitejs/plugin-react';
import tailwindcss from '@tailwindcss/vite';

const COMPRESSIBLE_EXT = new Set(['.js', '.mjs', '.css', '.html', '.svg', '.json']);

function precompressGzip(): Plugin {
  let outDir = 'dist';
  return {
    name: 'rustflux-precompress-gzip',
    apply: 'build',
    configResolved(config) {
      outDir = path.resolve(config.root, config.build.outDir);
    },
    closeBundle() {
      const walk = (dir: string) => {
        if (!fs.existsSync(dir)) return;
        for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
          const full = path.join(dir, entry.name);
          if (entry.isDirectory()) {
            walk(full);
          } else if (entry.isFile() && COMPRESSIBLE_EXT.has(path.extname(entry.name))) {
            const raw = fs.readFileSync(full);
            if (raw.length < 256) continue;
            const gz = gzipSync(raw, { level: 9 });
            if (gz.length < raw.length) {
              fs.writeFileSync(`${full}.gz`, gz);
            }
          }
        }
      };
      walk(outDir);
    },
  };
}

export default defineConfig({
  base: '/console/',
  plugins: [react(), tailwindcss(), precompressGzip()],
  server: {
    port: 5173,
    proxy: {
      '/v1': {
        target: process.env.RUSTFLUX_API_TARGET ?? 'http://127.0.0.1:8080',
        changeOrigin: true,
      },
      '/healthz': {
        target: process.env.RUSTFLUX_API_TARGET ?? 'http://127.0.0.1:8080',
        changeOrigin: true,
      },
      '/readyz': {
        target: process.env.RUSTFLUX_API_TARGET ?? 'http://127.0.0.1:8080',
        changeOrigin: true,
      },
    },
  },
  build: {
    outDir: 'dist',
    emptyOutDir: true,
    sourcemap: false,
    rollupOptions: {
      output: {
        manualChunks(id) {
          if (id.includes('node_modules/react-router')) return 'router-vendor';
          if (
            id.includes('node_modules/react/') ||
            id.includes('node_modules/react-dom/') ||
            id.includes('node_modules/scheduler/')
          ) {
            return 'react-vendor';
          }
          if (id.includes('node_modules/lucide-react')) return 'icons-vendor';
          return undefined;
        },
      },
    },
  },
});
