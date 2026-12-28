import { defineConfig } from 'vite'

// Keep API calls same-origin, including preflights to the Spring gateway.
const proxy = {
  '/api/v1': {
    target: process.env.APEX_GATEWAY || 'http://127.0.0.1:8080',
    changeOrigin: true,
    configure(proxy) {
      proxy.on('proxyReq', request => request.removeHeader('origin'))
    },
  },
}

export default defineConfig({ server: { proxy }, preview: { proxy } })
