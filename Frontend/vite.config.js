import process from 'node:process'
import react from '@vitejs/plugin-react'
import { defineConfig, loadEnv } from 'vite'

// https://vite.dev/config/
export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), '')
  const backendTarget = env.VITE_DEV_BACKEND || 'http://localhost:8000'

  return {
    devtools: {
      // Remove this `apply` property to enable devtools for build as well
      apply: 'serve',
    },
    plugins: [react()],
    server: {
      proxy: {
        '/api': backendTarget,
        '/auth': backendTarget,
        '/rate-limit': backendTarget,
        '/health': backendTarget,
      },
    },
  }
})
