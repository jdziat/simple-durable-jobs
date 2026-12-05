// Per-route document.title (audit A11Y-15). Pure helpers plus one DOM write so
// the title logic is unit-testable without a browser.

export const APP_NAME: string = (import.meta.env?.VITE_APP_NAME as string | undefined) ?? 'Durable Jobs'

const SEPARATOR = ' · '

const ROUTE_LABELS: Record<string, string> = {
  '/': 'Dashboard',
  '/jobs': 'Jobs',
  '/queues': 'Queues',
  '/scheduled': 'Scheduled',
  '/workflows': 'Workflows',
  '/components': 'Component gallery',
}

/** First 8 characters of an id, enough to tell jobs apart in a tab strip. */
export function shortId(id: string): string {
  return id.length > 8 ? id.slice(0, 8) : id
}

/** decodeURIComponent throws URIError on a malformed escape such as "%"; a bad link must still render. */
export function safeDecode(value: string): string {
  try {
    return decodeURIComponent(value)
  } catch {
    return value
  }
}

/** Joins non-empty labels most-specific first and appends the app name. */
export function formatTitle(...parts: Array<string | null | undefined | false>): string {
  const labels = parts.filter((p): p is string => typeof p === 'string' && p.trim() !== '')
  return [...labels, APP_NAME].join(SEPARATOR)
}

/** Title for a route before any data has loaded. Unknown paths fall back to the dashboard, as the router does. */
export function titleForPath(path: string): string {
  const job = path.match(/^\/jobs\/([^/]+)$/)
  if (job) return formatTitle(`Job ${shortId(safeDecode(job[1]))}`)
  const workflow = path.match(/^\/workflows\/([^/]+)$/)
  if (workflow) return formatTitle(`Workflow ${shortId(safeDecode(workflow[1]))}`)
  return formatTitle(ROUTE_LABELS[path] ?? ROUTE_LABELS['/'])
}

/** Title once a job has loaded: id first, then what it is and where it stands. */
export function jobTitle(id: string, type?: string, status?: string): string {
  return formatTitle(`Job ${shortId(id)}`, type, status)
}

/** Title for a list route whose first load failed ("Couldn't load queues · Durable Jobs"). */
export function loadFailedTitle(what: string): string {
  return formatTitle(`Couldn't load ${what}`)
}

/** Title for a route whose entity is missing or failed to load. */
export function notFoundTitle(): string {
  return formatTitle('Not found')
}

export function setDocumentTitle(title: string): void {
  if (typeof document === 'undefined') return
  if (document.title !== title) document.title = title
}
