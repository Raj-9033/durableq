// Typed client for the DurableQ API. Polling and caching come from TanStack Query.

// vite.config.ts refuses to build for production without VITE_API_URL, so the localhost
// fallback only ever applies to `npm run dev`.
export const API_URL: string = (import.meta.env.VITE_API_URL || 'http://localhost:8000').replace(/\/+$/, '')
const TOKEN_KEY = 'durableq-admin-token'

export type JobStatus = 'queued' | 'running' | 'succeeded' | 'failed' | 'dead'
export type RunStatus = 'running' | 'succeeded' | 'failed'
export const JOB_STATUSES: JobStatus[] = ['queued', 'running', 'succeeded', 'failed', 'dead']
export const FINAL_STATUSES: string[] = ['succeeded', 'failed', 'dead']
export const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i

export interface Job {
  id: string
  queue: string
  kind: string
  payload: Record<string, unknown>
  priority: number
  status: JobStatus
  attempts: number
  max_attempts: number
  run_at: string
  lease_owner: string | null
  lease_expires_at: string | null
  last_heartbeat_at: string | null
  last_error: string | null
  result: unknown
  idempotency_key: string | null
  dag_run_id: string | null
  task_name: string | null
  created_at: string
  updated_at: string
  finished_at: string | null
}

export interface JobEvent {
  id: number
  job_id: string
  at: string
  type: string
  detail: Record<string, unknown>
}

export interface Stats {
  by_status: Record<JobStatus, number>
  throughput_per_minute: { minute: string; succeeded: number; failed: number }[]
  oldest_ready_job_age_seconds: number
  retries_last_hour: number
}

export interface DagDef {
  name: string
  schedule: string | null
  paused: boolean
  tasks: { name: string; deps: string[] }[]
}

export interface DagRun {
  id: string
  dag: string
  logical_date: string
  status: RunStatus
  total_tasks: number
  created_at: string
  finished_at: string | null
}

export interface RunTask {
  name: string
  deps: string[]
  status: JobStatus | 'pending'
  job: Pick<Job, 'id' | 'status' | 'attempts' | 'last_error' | 'created_at' | 'finished_at'> | null
}

export type RunDetail = DagRun & { tasks: RunTask[] }

export class ApiError extends Error {
  status: number
  constructor(status: number, message: string) {
    super(message)
    this.status = status
  }
}

// sessionStorage: the token is forgotten when the tab closes (shared machines, public demo).
export const adminToken = {
  get: () => sessionStorage.getItem(TOKEN_KEY) ?? '',
  set: (t: string) => {
    const v = t.trim()
    if (v) sessionStorage.setItem(TOKEN_KEY, v)
    else sessionStorage.removeItem(TOKEN_KEY)
  },
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${API_URL}${path}`, init)
  if (!res.ok) {
    const body = await res.json().catch(() => ({}))
    // FastAPI sends a string for HTTPException, a list of objects for validation errors.
    throw new ApiError(res.status, typeof body.detail === 'string' ? body.detail : res.statusText)
  }
  return res.json()
}

export const get = <T,>(path: string) => request<T>(path)

export function post<T>(path: string, opts: { admin?: boolean; body?: unknown } = {}) {
  const headers: Record<string, string> = { 'Content-Type': 'application/json' }
  if (opts.admin) headers.Authorization = `Bearer ${adminToken.get()}`
  return request<T>(path, {
    method: 'POST',
    headers,
    body: opts.body === undefined ? undefined : JSON.stringify(opts.body),
  })
}

export function query(params: Record<string, string | undefined>): string {
  const q = new URLSearchParams()
  for (const [k, v] of Object.entries(params)) if (v) q.set(k, v)
  const s = q.toString()
  return s ? `?${s}` : ''
}
