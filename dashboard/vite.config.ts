import tailwindcss from '@tailwindcss/vite'
import react from '@vitejs/plugin-react'
import { defineConfig, loadEnv } from 'vite'

export default defineConfig(({ command, mode }) => {
  // A production build without an API URL would ship a dashboard that calls the
  // visitor's own localhost. Fail the build instead.
  if (command === 'build' && !loadEnv(mode, process.cwd()).VITE_API_URL) {
    throw new Error('VITE_API_URL must be set for production builds (see .env.example)')
  }
  return { plugins: [react(), tailwindcss()] }
})
