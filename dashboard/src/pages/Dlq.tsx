import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { ApiError, get, post, type Job } from '../api'
import { shortId, time } from '../format'
import { AdminTokenField, button, Card, ErrorBox, Loading, Table, td, useAdminToken } from '../components/ui'

export function Dlq() {
  const qc = useQueryClient()
  const [token, setToken] = useAdminToken()
  const dead = useQuery({ queryKey: ['dlq'], queryFn: () => get<Job[]>('/dlq'), refetchInterval: 2000 })
  const replay = useMutation({
    mutationFn: (id: string) => post<Job>(`/dlq/${id}/replay`, { admin: true }),
    onSuccess: () => qc.invalidateQueries(),
  })
  const replayError = replay.error instanceof ApiError && replay.error.status === 401
    ? 'Replay needs the admin token (set it above).' : replay.error
  return (
    <Card title="Dead-letter queue" actions={<AdminTokenField token={token} onChange={setToken} />}>
      <p className="mb-3 text-sm text-ink-2">
        Jobs that used up all their attempts. Replay sends one back to the queue with a fresh attempt budget.
      </p>
      <ErrorBox error={dead.error} />
      <ErrorBox error={replayError} />
      {dead.data?.length === 100 && <p className="mb-2 text-xs text-ink-2">Showing the newest 100 dead jobs.</p>}
      {dead.isLoading ? <Loading /> : (
        <Table head={['Job', 'Kind', 'Attempts', 'Died', 'Last error', '']} empty={!dead.data?.length}>
          {(dead.data ?? []).map((j) => (
            <tr key={j.id}>
              <td className={td}><a className="font-mono text-blue-700 underline" href={`#/jobs/${j.id}`}>{shortId(j.id)}</a></td>
              <td className={td}>{j.task_name ? `${j.kind} · ${j.task_name}` : j.kind}</td>
              <td className={`${td} tabular-nums`}>{j.attempts}/{j.max_attempts}</td>
              <td className={`${td} whitespace-nowrap`}>{time(j.finished_at)}</td>
              <td className={`${td} max-w-sm truncate text-red-800`} title={j.last_error ?? ''}>{j.last_error}</td>
              <td className={td}>
                <button className={button} disabled={replay.isPending || !token}
                        onClick={() => replay.mutate(j.id)} aria-label={`Replay job ${shortId(j.id)}`}>
                  Replay
                </button>
              </td>
            </tr>
          ))}
        </Table>
      )}
    </Card>
  )
}
