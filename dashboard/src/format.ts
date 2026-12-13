export const shortId = (id: string) => id.slice(0, 8)

export function time(iso: string | null): string {
  return iso ? new Date(iso).toLocaleString(undefined, { dateStyle: 'short', timeStyle: 'medium' }) : '—'
}

export function duration(from: string | null, to: string | null): string {
  if (!from || !to) return '—'
  const s = (new Date(to).getTime() - new Date(from).getTime()) / 1000
  if (s < 1) return `${Math.round(s * 1000)} ms`
  if (s < 120) return `${s.toFixed(1)} s`
  return `${(s / 60).toFixed(1)} min`
}

/** Logical dates are UTC schedule ticks; show them in UTC so they match the schedule. */
export function utc(iso: string): string {
  return new Date(iso).toISOString().slice(0, 16).replace('T', ' ') + ' UTC'
}
