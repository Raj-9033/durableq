import { useQuery } from '@tanstack/react-query'
import { useState } from 'react'
import { get, query, type DagDef, type DagRun, type RunDetail } from '../api'
import { duration, shortId, time, utc } from '../format'
import { DagGraph } from '../components/DagGraph'
import { Card, ErrorBox, input, Loading, StatusBadge, Table, td } from '../components/ui'

export function DagRuns() {
  const [dag, setDag] = useState('')
  const dags = useQuery({ queryKey: ['dags'], queryFn: () => get<DagDef[]>('/dags') })
  const runs = useQuery({
    queryKey: ['runs', dag],
    queryFn: () => get<DagRun[]>(`/dag-runs${query({ dag, limit: '100' })}`),
    refetchInterval: 2000,
  })
  return (
    <div className="space-y-4">
      <div className="grid gap-3 md:grid-cols-2">
        {(dags.data ?? []).map((d) => (
          <Card key={d.name} title={d.name}>
            <p className="text-sm text-ink-2">
              {d.tasks.length} tasks · schedule <code>{d.schedule ?? '—'}</code>{d.paused && ' · paused (backfill / demo only)'}
            </p>
          </Card>
        ))}
      </div>
      <Card title="DAG runs" actions={
        <label className="text-xs text-ink-2">DAG{' '}
          <select className={input} value={dag} onChange={(e) => setDag(e.target.value)}>
            <option value="">all</option>
            {(dags.data ?? []).map((d) => <option key={d.name}>{d.name}</option>)}
          </select>
        </label>
      }>
        <ErrorBox error={dags.error} />
      <ErrorBox error={runs.error} />
        {runs.isLoading ? <Loading /> : (
          <Table head={['Run', 'DAG', 'Logical date', 'Status', 'Started', 'Took']} empty={!runs.data?.length}>
            {(runs.data ?? []).map((r) => (
              <tr key={r.id} className="hover:bg-neutral-50">
                <td className={td}><a className="font-mono text-blue-700 underline" href={`#/dags/${r.id}`}>{shortId(r.id)}</a></td>
                <td className={td}>{r.dag}</td>
                <td className={`${td} whitespace-nowrap`}>{utc(r.logical_date)}</td>
                <td className={td}><StatusBadge status={r.status} /></td>
                <td className={`${td} whitespace-nowrap`}>{time(r.created_at)}</td>
                <td className={`${td} tabular-nums`}>{duration(r.created_at, r.finished_at)}</td>
              </tr>
            ))}
          </Table>
        )}
      </Card>
    </div>
  )
}

export function RunDetailPage({ id }: { id: string }) {
  const run = useQuery({
    queryKey: ['run', id],
    queryFn: () => get<RunDetail>(`/dag-runs/${id}`),
    // Stop polling once the run has finished (or can't be loaded).
    refetchInterval: (q) => (q.state.error || (q.state.data && q.state.data.status !== 'running') ? false : 2000),
  })
  const r = run.data
  if (run.error) return <ErrorBox error={run.error} />
  if (!r) return <Loading />
  return (
    <div className="space-y-4">
      <Card title={`${r.dag} · ${utc(r.logical_date)}`} actions={<StatusBadge status={r.status} />}>
        <DagGraph tasks={r.tasks} />
        <p className="mt-2 text-xs text-ink-2">Click a task to open its job. Dashed = not enqueued yet (waiting on dependencies).</p>
      </Card>
      <Card title="Tasks">
        <Table head={['Task', 'Depends on', 'Status', 'Attempts', 'Took', 'Error']}>
          {r.tasks.map((t) => (
            <tr key={t.name}>
              <td className={td}>{t.job ? <a className="text-blue-700 underline" href={`#/jobs/${t.job.id}`}>{t.name}</a> : t.name}</td>
              <td className={`${td} text-ink-2`}>{t.deps.join(', ') || '—'}</td>
              <td className={td}><StatusBadge status={t.status} /></td>
              <td className={`${td} tabular-nums`}>{t.job?.attempts ?? '—'}</td>
              <td className={`${td} tabular-nums`}>{t.job ? duration(t.job.created_at, t.job.finished_at) : '—'}</td>
              <td className={`${td} max-w-xs truncate text-red-800`} title={t.job?.last_error ?? ''}>{t.job?.last_error}</td>
            </tr>
          ))}
        </Table>
        <p className="mt-2 text-xs text-ink-2">Run id <span className="font-mono">{shortId(r.id)}</span></p>
      </Card>
    </div>
  )
}
