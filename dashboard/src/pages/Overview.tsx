import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { ApiError, get, post, type Stats } from '../api'
import { ThroughputChart } from '../components/ThroughputChart'
import { button, Card, ErrorBox, Loading } from '../components/ui'

function Tile({ label, value, hint }: { label: string; value: string | number; hint?: string }) {
  return (
    <div className="rounded-lg border border-hairline bg-white p-4 shadow-sm">
      <div className="text-xs font-medium uppercase tracking-wide text-ink-2">{label}</div>
      <div className="mt-1 text-2xl font-semibold tabular-nums">{value}</div>
      {hint && <div className="mt-0.5 text-xs text-ink-2">{hint}</div>}
    </div>
  )
}

export function Overview() {
  const qc = useQueryClient()
  const stats = useQuery({ queryKey: ['stats'], queryFn: () => get<Stats>('/stats'), refetchInterval: 2000 })
  const demo = useMutation({
    mutationFn: () => post<{ llm_jobs: number; dag_runs: string[] }>('/demo/run'),
    onSuccess: () => qc.invalidateQueries(),
  })

  const s = stats.data
  const demoMessage = demo.isSuccess
    ? `Enqueued ${demo.data.llm_jobs} simulated LLM jobs and ${demo.data.dag_runs.length} DAG runs. Watch them below.`
    : demo.error instanceof ApiError && demo.error.status === 429
      ? 'Demo is rate-limited per visitor. Try again in a minute.'
      : null

  return (
    <div className="space-y-4">
      <Card
        title="Try it"
        actions={<button className={button} onClick={() => demo.mutate()} disabled={demo.isPending}>
          {demo.isPending ? 'Starting…' : 'Run demo'}
        </button>}
      >
        <p className="text-sm text-ink-2">
          Enqueues 20 jobs against a simulated LLM provider (random latency, 429s and 500s, a shared token budget),
          a fan-out/fan-in DAG run, and the NYC taxi ETL DAG. Workers pick them up within a second.
        </p>
        <p aria-live="polite" className="mt-2 text-sm">{demoMessage}</p>
        {demo.error && !(demo.error instanceof ApiError && demo.error.status === 429) && <ErrorBox error={demo.error} />}
      </Card>

      <ErrorBox error={stats.error} />
      {!s ? (!stats.error && <Loading />) : (
        <>
          <div className="grid grid-cols-2 gap-3 md:grid-cols-4">
            <Tile label="Queued" value={s.by_status.queued}
                  hint={`oldest ready: ${s.oldest_ready_job_age_seconds.toFixed(1)} s`} />
            <Tile label="Running" value={s.by_status.running} />
            <Tile label="Succeeded" value={s.by_status.succeeded.toLocaleString()} />
            <Tile label="Failed / dead" value={`${s.by_status.failed} / ${s.by_status.dead}`}
                  hint={`${s.retries_last_hour} retries in the last hour`} />
          </div>
          <Card title="Throughput (jobs finished per minute)">
            <ThroughputChart data={s.throughput_per_minute} />
          </Card>
        </>
      )}
    </div>
  )
}
