// k6: fill the queue with N no-op jobs through the real HTTP API.
// Run by bench/run.py; env: API, TOKEN, N (jobs), VUS (concurrent clients).
import http from 'k6/http'
import { check } from 'k6'

export const options = {
  scenarios: {
    fill: {
      executor: 'shared-iterations',
      vus: Number(__ENV.VUS || 50),
      iterations: Number(__ENV.N || 10000),
      maxDuration: '10m',
    },
  },
}

const params = {
  headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${__ENV.TOKEN}` },
}

export default function () {
  const res = http.post(`${__ENV.API}/jobs`, JSON.stringify({ kind: 'noop', payload: {} }), params)
  check(res, { 'enqueued (201)': (r) => r.status === 201 })
}

export function handleSummary(data) {
  return { '/out/k6-summary.json': JSON.stringify(data) }
}
