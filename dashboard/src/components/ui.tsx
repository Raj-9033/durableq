import { useState, type ReactNode } from 'react'
import { adminToken, ApiError } from '../api'

/** The admin token, kept in localStorage and in React state so the UI re-renders on change. */
export function useAdminToken(): [string, (t: string) => void] {
  const [token, setToken] = useState(adminToken.get())
  return [token, (t) => { adminToken.set(t); setToken(t) }]
}

const STATUS_STYLE: Record<string, string> = {
  queued: 'bg-neutral-100 text-neutral-700 ring-neutral-300',
  pending: 'bg-white text-neutral-500 ring-neutral-300 ring-dashed',
  running: 'bg-blue-50 text-blue-800 ring-blue-300',
  succeeded: 'bg-green-50 text-good-text ring-green-300',
  failed: 'bg-red-50 text-red-800 ring-red-300',
  dead: 'bg-red-100 text-red-900 ring-red-400',
}
const STATUS_ICON: Record<string, string> = {
  queued: '○', pending: '◌', running: '◐', succeeded: '✓', failed: '✕', dead: '☠',
}

/** Status is always icon + text, never color alone. */
export function StatusBadge({ status }: { status: string }) {
  return (
    <span className={`inline-flex items-center gap-1 rounded-full px-2 py-0.5 text-xs font-medium ring-1 ${STATUS_STYLE[status] ?? ''}`}>
      <span aria-hidden="true">{STATUS_ICON[status]}</span>
      {status}
    </span>
  )
}

export function Card({ title, children, actions }: { title?: string; children: ReactNode; actions?: ReactNode }) {
  return (
    <section className="rounded-lg border border-hairline bg-white p-4 shadow-sm">
      {(title || actions) && (
        <div className="mb-3 flex items-center justify-between gap-2">
          {title && <h2 className="text-sm font-semibold text-ink">{title}</h2>}
          {actions}
        </div>
      )}
      {children}
    </section>
  )
}

export function ErrorBox({ error }: { error: unknown }) {
  if (!error) return null
  // fetch() itself failed (no HTTP response): on the free demo the server is asleep.
  const msg = error instanceof ApiError
    ? `${error.status}: ${error.message}`
    : error instanceof TypeError
      ? "Can't reach the API. The free demo server sleeps when idle and takes about a minute to wake up; this page keeps retrying."
      : String(error)
  return <p role="alert" className="rounded border border-red-200 bg-red-50 p-2 text-sm text-red-800">{msg}</p>
}

export function Loading() {
  return <p className="text-sm text-ink-2" aria-live="polite">Loading…</p>
}

export function Table({ head, children, empty }: { head: string[]; children: ReactNode; empty?: boolean }) {
  return (
    <div className="overflow-x-auto">
      <table className="w-full text-left text-sm">
        <thead className="border-b border-hairline text-xs uppercase tracking-wide text-ink-2">
          <tr>{head.map((h) => <th key={h} scope="col" className="px-2 py-2 font-medium">{h}</th>)}</tr>
        </thead>
        <tbody className="divide-y divide-hairline">{children}</tbody>
      </table>
      {empty && <p className="p-4 text-center text-sm text-ink-2">Nothing here yet.</p>}
    </div>
  )
}

export const td = 'px-2 py-2 align-top'
export const button =
  'rounded-md bg-ink px-3 py-1.5 text-sm font-medium text-white hover:bg-neutral-700 disabled:opacity-50 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-600'
export const input =
  'rounded-md border border-neutral-300 bg-white px-2 py-1 text-sm focus-visible:outline-2 focus-visible:outline-blue-600'

export function Json({ value }: { value: unknown }) {
  return (
    <pre className="max-h-64 overflow-auto rounded bg-neutral-900 p-3 text-xs text-neutral-100">
      {JSON.stringify(value, null, 2)}
    </pre>
  )
}

export function AdminTokenField({ token, onChange }: { token: string; onChange: (t: string) => void }) {
  return (
    <label className="flex items-center gap-2 text-xs text-ink-2">
      Admin token
      <input
        type="password"
        className={`${input} w-36`}
        value={token}
        placeholder="for replay"
        onChange={(e) => onChange(e.target.value)}
      />
    </label>
  )
}
