import { useEffect, useState } from 'react'
import { API_URL, UUID_RE } from './api'
import { DagRuns, RunDetailPage } from './pages/Dags'
import { Dlq } from './pages/Dlq'
import { JobDetail, Jobs } from './pages/Jobs'
import { Overview } from './pages/Overview'

// Hash routing (#/jobs/<id>): works on any static host with no rewrite rules or router library.
function useRoute(): string[] {
  const [hash, setHash] = useState(location.hash)
  useEffect(() => {
    const onChange = () => setHash(location.hash)
    addEventListener('hashchange', onChange)
    return () => removeEventListener('hashchange', onChange)
  }, [])
  return hash.replace(/^#\/?/, '').split('/').filter(Boolean)
}

const NAV = [['', 'Overview'], ['jobs', 'Jobs'], ['dags', 'DAG runs'], ['dlq', 'Dead letters']]

export default function App() {
  const [page = '', id] = useRoute()
  const notFound = <p className="text-sm text-ink-2">Not found. <a className="underline" href="#/">Back to overview</a></p>
  const detail = (el: React.ReactNode) => (UUID_RE.test(id) ? el : notFound)
  const view =
    page === 'jobs' ? (id ? detail(<JobDetail id={id} />) : <Jobs />)
    : page === 'dags' ? (id ? detail(<RunDetailPage id={id} />) : <DagRuns />)
    : page === 'dlq' ? <Dlq />
    : <Overview />

  return (
    <div className="min-h-screen">
      <header className="border-b border-hairline bg-white">
        <div className="mx-auto flex max-w-6xl flex-wrap items-center gap-x-6 gap-y-2 px-4 py-3">
          <a href="#/" className="text-lg font-semibold">DurableQ</a>
          <nav aria-label="Main" className="flex gap-1">
            {NAV.map(([path, label]) => (
              <a key={path} href={`#/${path}`} aria-current={page === path ? 'page' : undefined}
                 className="rounded-md px-3 py-1.5 text-sm text-ink-2 hover:bg-neutral-100 aria-[current=page]:bg-neutral-900 aria-[current=page]:text-white">
                {label}
              </a>
            ))}
          </nav>
          <span className="ml-auto text-xs text-ink-2">API: {API_URL}</span>
        </div>
      </header>
      <main className="mx-auto max-w-6xl p-4">{view}</main>
      <footer className="mx-auto max-w-6xl px-4 pb-6 text-xs text-ink-2">
        Durable jobs on plain PostgreSQL
        {import.meta.env.VITE_REPO_URL && <> · <a className="underline" href={import.meta.env.VITE_REPO_URL}>source code</a></>}
      </footer>
    </div>
  )
}
