import type { RunTask } from '../api'

const NODE_W = 150, NODE_H = 40, COL_GAP = 60, ROW_GAP = 16

const FILL: Record<string, string> = {
  pending: '#ffffff', queued: '#f5f5f5', running: '#eff6ff',
  succeeded: '#f0fdf4', failed: '#fef2f2', dead: '#fee2e2',
}
const STROKE: Record<string, string> = {
  pending: '#a3a3a3', queued: '#737373', running: '#2563eb',
  succeeded: '#0aac23', failed: '#dc3c3d', dead: '#991b1b',
}
const ICON: Record<string, string> = {
  pending: '◌', queued: '○', running: '◐', succeeded: '✓', failed: '✕', dead: '☠',
}

/** Layered DAG layout: a task's column is the length of its longest dependency chain. */
export function DagGraph({ tasks }: { tasks: RunTask[] }) {
  const depth = new Map<string, number>()
  for (const t of tasks) depth.set(t.name, Math.max(0, ...t.deps.map((d) => (depth.get(d) ?? 0) + 1)))
  const columns: RunTask[][] = []
  for (const t of tasks) (columns[depth.get(t.name)!] ??= []).push(t)
  const pos = new Map<string, { x: number; y: number }>()
  const tallest = Math.max(...columns.map((c) => c.length))
  const height = tallest * (NODE_H + ROW_GAP)
  columns.forEach((col, ci) =>
    col.forEach((t, ri) => {
      const offset = (height - col.length * (NODE_H + ROW_GAP)) / 2
      pos.set(t.name, { x: ci * (NODE_W + COL_GAP), y: offset + ri * (NODE_H + ROW_GAP) })
    }),
  )
  const width = columns.length * (NODE_W + COL_GAP) - COL_GAP

  return (
    <div className="overflow-x-auto">
      <svg viewBox={`-2 -2 ${width + 4} ${height + 4}`} width={width + 4} height={height + 4}
           role="group" aria-label="Task graph with task states">
        {tasks.flatMap((t) =>
          t.deps.map((d) => {
            const a = pos.get(d)!, b = pos.get(t.name)!
            const x1 = a.x + NODE_W, y1 = a.y + NODE_H / 2, x2 = b.x, y2 = b.y + NODE_H / 2
            const mid = (x1 + x2) / 2
            return <path key={`${d}-${t.name}`} d={`M${x1},${y1} C${mid},${y1} ${mid},${y2} ${x2},${y2}`}
                         fill="none" stroke="#a3a3a3" strokeWidth={1.5} />
          }),
        )}
        {tasks.map((t) => {
          const p = pos.get(t.name)!
          const label = `${t.name}: ${t.status}`
          const node = (
            <g transform={`translate(${p.x},${p.y})`}>
              <title>{label}</title>
              <rect width={NODE_W} height={NODE_H} rx={6} fill={FILL[t.status]} stroke={STROKE[t.status]}
                    strokeWidth={1.5} strokeDasharray={t.status === 'pending' ? '4 3' : undefined} />
              <text x={10} y={NODE_H / 2} dominantBaseline="middle" className="text-[12px]" fill="#191919">
                <tspan fill={STROKE[t.status]}>{ICON[t.status]}</tspan> {t.name}
              </text>
            </g>
          )
          // Tasks with a job are links (keyboard + screen reader); pending ones aren't focusable.
          return t.job
            ? <a key={t.name} href={`#/jobs/${t.job.id}`} aria-label={label} className="dag-node">{node}</a>
            : <g key={t.name} role="img" aria-label={label}>{node}</g>
        })}
      </svg>
    </div>
  )
}
