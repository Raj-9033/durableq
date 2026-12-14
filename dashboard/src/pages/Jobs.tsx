import { keepPreviousData, useQuery } from '@tanstack/react-query'
import { useState } from 'react'
import { FINAL_STATUSES, get, JOB_STATUSES, query, type Job, type JobEvent } from '../api'
import { duration, shortId, time } from '../format'
import { Card, ErrorBox, input, Json, Loading, StatusBadge, Table, td } from '../components/ui'

export function Jobs() {
  const [status, setStatus] = useState('')
  const [kind, setKind] = useState('')
  const [cursors, setCursors] = useState<{ before: string; before_id: string }[]>([])
  const cursor = cursors.at(-1)
  const jobs = useQuery({
    queryKey: ['jobs', status, kind, cursor],
    queryFn: () => get<Job[]>(`/jobs${query({ status, kind, limit: '50', ...cursor })}`),
    refetchInterval: 2000,
    placeholderData: keepPreviousData, // no "Loading…" flash between pages
  })
  const reset = () => setCursors([])
  const rows = jobs.data ?? []

  return (
    <Card title="Jobs" actions={
      <div className="flex flex-wrap items-center gap-2">
        <label className="text-xs text-ink-2">Status{' '}
          <select className={input} value={status} onChange={(e) => { setStatus(e.target.value); reset() }}>
            <option value="">all</option>
            {JOB_STATUSES.map((s) => <option key={s}>{s}</option>)}
          </select>
        </label>
        <label className="text-xs text-ink-2">Kind{' '}
          <input className={`${input} w-32`} value={kind} placeholder="e.g. fake_llm"
                 onChange={(e) => { setKind(e.target.value.trim()); reset() }} />
        </label>
      </div>
    }>
      <ErrorBox error={jobs.error} />
      {jobs.isLoading ? <Loading /> : (
        <Table head={['Job', 'Kind', 'Status', 'Attempts', 'Created', 'Took', 'Last error']} empty={!rows.length}>
          {rows.map((j) => (
            <tr key={j.id} className="hover:bg-neutral-50">
              <td className={td}><a className="font-mono text-blue-700 underline" href={`#/jobs/${j.id}`}>{shortId(j.id)}</a></td>
              <td className={td}>{j.task_name ? `${j.kind} · ${j.task_name}` : j.kind}</td>
              <td className={td}><StatusBadge status={j.status} /></td>
              <td className={`${td} tabular-nums`}>{j.attempts}/{j.max_attempts}</td>
              <td className={`${td} whitespace-nowrap`}>{time(j.created_at)}</td>
              <td className={`${td} tabular-nums`}>{duration(j.created_at, j.finished_at)}</td>
              <td className={`${td} max-w-xs truncate text-red-800`} title={j.last_error ?? ''}>{j.last_error}</td>
            </tr>
          ))}
        </Table>
      )}
      <div className="mt-3 flex gap-2 text-sm">
        <button className="underline disabled:opacity-40" disabled={!cursors.length} onClick={reset}>Newest</button>
        <button className="underline disabled:opacity-40" disabled={rows.length < 50}
                onClick={() => setCursors([...cursors, { before: rows[rows.length - 1].created_at, before_id: rows[rows.length - 1].id }])}>
          Older →
        </button>
      </div>
    </Card>
  )
}

export function JobDetail({ id }: { id: string }) {
  const job = useQuery({
    queryKey: ['job', id],
    queryFn: () => get<Job>(`/jobs/${id}`),
    // Stop polling once the job is finished (or can't be loaded).
    refetchInterval: (q) => (q.state.error || FINAL_STATUSES.includes(q.state.data?.status ?? '') ? false : 2000),
  })
  const live = !job.error && !FINAL_STATUSES.includes(job.data?.status ?? '')
  const events = useQuery({
    queryKey: ['events', id],
    queryFn: () => get<JobEvent[]>(`/jobs/${id}/events`),
    refetchInterval: live ? 2000 : false,
  })
  const j = job.data
  if (job.error) return <ErrorBox error={job.error} />
  if (!j) return <Loading />
  const fields: [string, React.ReactNode][] = [
    ['Status', <StatusBadge status={j.status} />], ['Kind', j.kind], ['Queue', j.queue],
    ['Attempts', `${j.attempts} / ${j.max_attempts}`], ['Priority', j.priority],
    ['Idempotency key', j.idempotency_key ?? '—'], ['Lease owner', j.lease_owner ?? '—'],
    ['Lease expires', time(j.lease_expires_at)], ['Run at', time(j.run_at)],
    ['Created', time(j.created_at)], ['Finished', time(j.finished_at)],
    ['DAG run', j.dag_run_id ? <a className="text-blue-700 underline" href={`#/dags/${j.dag_run_id}`}>{shortId(j.dag_run_id)} · {j.task_name}</a> : '—'],
  ]
  return (
    <div className="grid gap-4 lg:grid-cols-2">
      <Card title={`Job ${shortId(j.id)}`}>
        <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1 text-sm">
          {fields.map(([k, v]) => <div key={k} className="contents"><dt className="text-ink-2">{k}</dt><dd>{v}</dd></div>)}
        </dl>
        {j.last_error && <p className="mt-3 rounded bg-red-50 p-2 text-sm text-red-800">{j.last_error}</p>}
        <h3 className="mt-4 mb-1 text-xs font-semibold uppercase text-ink-2">Payload</h3>
        <Json value={j.payload} />
        <h3 className="mt-4 mb-1 text-xs font-semibold uppercase text-ink-2">Result</h3>
        <Json value={j.result} />
      </Card>
      <Card title="Event timeline">
        <ErrorBox error={events.error} />
        <ol className="relative space-y-3 border-l border-hairline pl-4">
          {(events.data ?? []).map((e) => (
            <li key={e.id}>
              <span className="absolute -left-1.5 mt-1.5 h-3 w-3 rounded-full border-2 border-white bg-neutral-400" aria-hidden="true" />
              <div className="text-sm font-medium">{e.type.replaceAll('_', ' ')}</div>
              <div className="text-xs text-ink-2">{time(e.at)}</div>
              {Object.keys(e.detail).length > 0 && (
                <div className="mt-0.5 font-mono text-xs text-ink-2">
                  {Object.entries(e.detail).map(([k, v]) => `${k}=${typeof v === 'string' ? v : JSON.stringify(v)}`).join('  ')}
                </div>
              )}
            </li>
          ))}
        </ol>
      </Card>
    </div>
  )
}
