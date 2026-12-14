import { useState } from 'react'
import type { Stats } from '../api'

type Point = Stats['throughput_per_minute'][number]

const W = 640, H = 180, PAD = { top: 12, right: 8, bottom: 24, left: 36 }
const GAP = 2 // surface-colored gap between stacked segments
const MINUTES = 30

/** Top-rounded bar segment: 4px round on the free end, square at the baseline. */
function bar(x: number, y: number, w: number, h: number, roundTop: boolean) {
  const r = roundTop ? Math.min(4, h, w / 2) : 0
  return `M${x},${y + h} V${y + r} Q${x},${y} ${x + r},${y} H${x + w - r} Q${x + w},${y} ${x + w},${y + r} V${y + h} Z`
}

/** Succeeded vs failed jobs per minute over the last 30 minutes (stacked columns). */
export function ThroughputChart({ data }: { data: Point[] }) {
  const [hover, setHover] = useState<number | null>(null)
  // Fill missing minutes with zeros so the time axis is continuous.
  const byMinute = new Map(data.map((p) => [new Date(p.minute).getTime(), p]))
  // Anchor to the newer of the browser clock and the server's newest minute, so a skewed
  // client clock can't hide the latest data.
  const now = Math.max(Math.floor(Date.now() / 60000) * 60000, ...byMinute.keys())
  const points = Array.from({ length: MINUTES }, (_, i) => {
    const t = now - (MINUTES - 1 - i) * 60000
    return { t, succeeded: byMinute.get(t)?.succeeded ?? 0, failed: byMinute.get(t)?.failed ?? 0 }
  })
  const max = Math.max(1, ...points.map((p) => p.succeeded + p.failed))
  const ticks = [...new Set([0, Math.ceil(max / 2), max])]
  const plotW = W - PAD.left - PAD.right, plotH = H - PAD.top - PAD.bottom
  const slot = plotW / MINUTES
  const barW = Math.min(24, slot * 0.7)
  const y = (v: number) => PAD.top + plotH - (v / max) * plotH
  const label = (t: number) => new Date(t).toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit' })
  const hovered = hover === null ? null : points[hover]

  return (
    <figure>
      <div className="mb-2 flex gap-4 text-xs text-ink-2" aria-hidden="true">
        <span className="flex items-center gap-1"><i className="h-2.5 w-2.5 rounded-sm bg-good" /> ✓ succeeded</span>
        <span className="flex items-center gap-1"><i className="h-2.5 w-2.5 rounded-sm bg-critical" /> ✕ failed / dead</span>
      </div>
      <div className="relative overflow-x-auto">
        <svg viewBox={`0 0 ${W} ${H}`} className="w-full min-w-[480px]" role="img"
             aria-label={`Jobs finished per minute, last ${MINUTES} minutes`}
             onMouseLeave={() => setHover(null)}>
          {ticks.map((v) => (
            <g key={v}>
              <line x1={PAD.left} x2={W - PAD.right} y1={y(v)} y2={y(v)} stroke="#e7e7e7" />
              <text x={PAD.left - 6} y={y(v)} textAnchor="end" dominantBaseline="middle" className="fill-ink-2 text-[10px]">{v}</text>
            </g>
          ))}
          {points.map((p, i) => {
            const x = PAD.left + i * slot + (slot - barW) / 2
            const okH = y(0) - y(p.succeeded)
            const badH = y(0) - y(p.failed)
            return (
              <g key={p.t}>
                {p.succeeded > 0 && <path d={bar(x, y(p.succeeded), barW, okH, p.failed === 0)} className="fill-good" />}
                {p.failed > 0 && (
                  <path d={bar(x, y(p.succeeded) - badH - (p.succeeded > 0 ? GAP : 0), barW, badH, true)} className="fill-critical" />
                )}
                {/* Hit target: the whole column slot, bigger than the mark. */}
                <rect x={PAD.left + i * slot} y={PAD.top} width={slot} height={plotH} fill="transparent"
                      onMouseEnter={() => setHover(i)} onClick={() => setHover(hover === i ? null : i)} />
              </g>
            )
          })}
          {[0, 10, 20, MINUTES - 1].map((i) => (
            <text key={i} x={PAD.left + i * slot + slot / 2} y={H - 6} textAnchor="middle" className="fill-ink-2 text-[10px]">
              {label(points[i].t)}
            </text>
          ))}
        </svg>
        {hovered && hover !== null && (
          <div className="pointer-events-none absolute top-0 rounded border border-hairline bg-white px-2 py-1 text-xs shadow"
               style={hover < MINUTES / 2
                 ? { left: `${((PAD.left + hover * slot) / W) * 100}%` }
                 : { right: `${100 - ((PAD.left + (hover + 1) * slot) / W) * 100}%` }}>
            <div className="font-medium">{label(hovered.t)}</div>
            <div>✓ {hovered.succeeded} succeeded</div>
            <div>✕ {hovered.failed} failed</div>
          </div>
        )}
      </div>
      <details className="mt-2 text-xs text-ink-2">
        <summary className="cursor-pointer">Show as table</summary>
        <table className="mt-1 w-full">
          <thead><tr><th scope="col" className="text-left">Minute</th><th scope="col" className="text-right">Succeeded</th><th scope="col" className="text-right">Failed</th></tr></thead>
          <tbody>
            {points.filter((p) => p.succeeded + p.failed > 0).map((p) => (
              <tr key={p.t}><td>{label(p.t)}</td><td className="text-right">{p.succeeded}</td><td className="text-right">{p.failed}</td></tr>
            ))}
          </tbody>
        </table>
      </details>
    </figure>
  )
}
