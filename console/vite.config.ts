// React 19 + Vite + Tailwind v4, a static SPA. `npm run build` emits a
// flat dist/ that the Controller go:embed's — no Node in production, no
// meta-framework (see architecture.md, "Console (frontend)").
import path from 'node:path'
import tailwindcss from '@tailwindcss/vite'
import react from '@vitejs/plugin-react'
import { defineConfig, type Plugin } from 'vite'

function consoleVersion(): Plugin {
  return {
    name: 'groundplane-console-version',
    generateBundle() {
      const tag = process.env.GP_CONSOLE_RELEASE
      const sourceBuild = process.env.SOURCE_KIND === 'source_ref'
      const commit = process.env.SOURCE_COMMIT
      if (!tag && !sourceBuild) return
      if (tag && sourceBuild) this.error('Specify either a Console release or a source commit')
      if (tag && !/^console\/v(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$/.test(tag)) {
        this.error('GP_CONSOLE_RELEASE must be a published Console tag')
      }
      if (sourceBuild && !/^[0-9a-f]{40}$/.test(commit ?? '')) {
        this.error('SOURCE_COMMIT must be a full Git commit for a source build')
      }
      const release = tag || `console/ref/${commit}`
      this.emitFile({
        type: 'asset',
        fileName: 'console-version.json',
        source: JSON.stringify({ release }),
      })
    },
  }
}

const controllerTarget = process.env.GP_API_URL || 'http://127.0.0.1:8080'

export default defineConfig({
  plugins: [react(), tailwindcss(), consoleVersion()],
  resolve: {
    alias: { '@': path.resolve(import.meta.dirname, './src') },
  },
  server: {
    proxy: {
      '/api': {
        target: controllerTarget,
        changeOrigin: false,
        ws: true,
      },
      '/github/app-registration/': {
        target: controllerTarget,
        changeOrigin: false,
      },
    },
  },
  build: {
    outDir: 'dist',
    emptyOutDir: true,
    rollupOptions: {
      output: {
        hashCharacters: 'hex',
        entryFileNames: 'assets/[name]-[hash:8].js',
        chunkFileNames: 'assets/[name]-[hash:8].js',
        assetFileNames: 'assets/[name]-[hash:8][extname]',
      },
    },
  },
})
