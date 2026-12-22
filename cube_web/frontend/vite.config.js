import http from 'node:http';
import { fileURLToPath, URL } from 'node:url';

import vue from '@vitejs/plugin-vue';
import { defineConfig } from 'vite';
import { viteStaticCopy } from 'vite-plugin-static-copy';

const cesiumSource = 'node_modules/cesium/Build/Cesium';
const cesiumBaseUrl = 'cesiumStatic';
const backendTarget = process.env.VITE_DEV_API_TARGET || 'http://127.0.0.1:50039';

// Vite's proxy defaults to agent:false (Connection: close). Inside the rootless
// podman slirp network that makes backend responses larger than ~64 KB stall
// for about 5 seconds before the rest of the body arrives. Keep upstream
// connections alive so API bodies stream immediately.
const backendAgent = new http.Agent({ keepAlive: true, maxSockets: 32 });
const backendProxy = () => ({ target: backendTarget, changeOrigin: true, agent: backendAgent });

export default defineConfig({
  define: {
    CESIUM_BASE_URL: JSON.stringify(`/${cesiumBaseUrl}`),
  },
  plugins: [
    vue(),
    viteStaticCopy({
      targets: [
        { src: `${cesiumSource}/ThirdParty/**/*`, dest: cesiumBaseUrl, rename: { stripBase: 4 } },
        { src: `${cesiumSource}/Workers/**/*`, dest: cesiumBaseUrl, rename: { stripBase: 4 } },
        { src: `${cesiumSource}/Assets/**/*`, dest: cesiumBaseUrl, rename: { stripBase: 4 } },
        { src: `${cesiumSource}/Widgets/**/*`, dest: cesiumBaseUrl, rename: { stripBase: 4 } },
      ],
    }),
  ],
  resolve: {
    alias: {
      '@': fileURLToPath(new URL('./src', import.meta.url)),
    },
  },
  build: {
    outDir: 'dist',
    emptyOutDir: true,
  },
  server: {
    host: '0.0.0.0',
    port: 50040,
    strictPort: true,
    // Allow external / reverse-proxied Host headers (Vite blocks unknown domains by default).
    allowedHosts: true,
    proxy: {
      '/v1': backendProxy(),
      '/api': backendProxy(),
      '/health': backendProxy(),
    },
  },
  preview: {
    host: '0.0.0.0',
    port: 50040,
    strictPort: true,
    allowedHosts: true,
  },
  test: {
    include: ['tests/unit/**/*.spec.js'],
    environment: 'jsdom',
    setupFiles: ['./tests/unit/setup.js'],
    globals: true,
  },
});
