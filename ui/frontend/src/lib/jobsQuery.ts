// URL <-> filter state for the Jobs page. Pure: no DOM, no Svelte, no clock
// (callers pass `now`). The hash `#/jobs?status=failed&q=x` is the source of
// truth; parse() accepts anything a human or a stale bookmark can produce and
// never throws, serialize() writes only non-default fields in a fixed order so
// the same filter always yields the same URL.

export const PAGE_LIMIT = 20
export const MAX_META_PAIRS = 5

/**
 * 'attention' is a UI-only value. ListJobs accepts exactly one status string
 * (no OR), and the server's status "failed" already matches failed AND
 * dead-lettered rows (a dead-lettered job is a failed job with dead_lettered_at
 * set), so "Needs attention" is that same single query. See serverStatus().
 */
export const STATUS_VALUES = [
  'attention',
  'pending',
  'running',
  'completed',
  'failed',
  'dead-lettered',
  'paused',
  'cancelled',
  'waiting',
  'retrying',
] as const
export type JobsStatus = (typeof STATUS_VALUES)[number]

export const STATUS_LABELS: Record<JobsStatus, string> = {
  attention: 'Needs attention',
  pending: 'Pending',
  running: 'Running',
  completed: 'Completed',
  failed: 'Failed',
  'dead-lettered': 'Dead-lettered',
  paused: 'Paused',
  cancelled: 'Cancelled',
  waiting: 'Waiting',
  retrying: 'Retrying',
}

export const SORT_KEYS = ['type', 'queue', 'status', 'attempt', 'createdAt'] as const
export type JobsSortKey = (typeof SORT_KEYS)[number]
export type SortDir = 'asc' | 'desc'

/** Column key -> the server's whitelisted sort_key. */
export const SERVER_SORT_KEY: Record<JobsSortKey, string> = {
  type: 'type',
  queue: 'queue',
  status: 'status',
  attempt: 'attempt',
  createdAt: 'created_at',
}

export const RANGE_PRESETS = ['15m', '1h', '24h', '7d'] as const

export interface JobsFilter {
  status: '' | JobsStatus
  queue: string
  type: string
  q: string
  tenant: string
  /** A relative offset ("1h": no older than 1h) or an absolute ISO instant. */
  since: string
  /** A relative offset ("10m": at least 10m old) or an absolute ISO instant. */
  until: string
  /** Metadata pairs, "key:value". */
  meta: string[]
  /** '' means "no explicit sort": the server applies its per-view default. */
  sort: '' | JobsSortKey
  dir: SortDir
  page: number
  /**
   * "All statuses, on purpose" (all=1). A bare #/jobs opens on Needs attention when
   * something has failed; this marks a link or a click on All as a deliberate
   * unfiltered view so that default does not apply to it. Only written with no status.
   */
  all: boolean
}

export function emptyFilter(): JobsFilter {
  return { status: '', queue: '', type: '', q: '', tenant: '', since: '', until: '', meta: [], sort: '', dir: 'desc', page: 1, all: false }
}

const MAX_TEXT = 256
const RELATIVE = /^(\d{1,4})([mhd])$/

/** True for "15m", "1h", "7d". */
export function isRelative(value: string): boolean {
  return RELATIVE.test(value)
}

function relativeMs(value: string): number | null {
  const m = RELATIVE.exec(value)
  if (!m) return null
  const n = Number(m[1])
  if (n <= 0) return null
  return n * { m: 60_000, h: 3_600_000, d: 86_400_000 }[m[2] as 'm' | 'h' | 'd']
}

/** A relative token or an absolute instant; anything else is dropped. */
function cleanTime(value: string | null): string {
  if (!value) return ''
  const v = value.trim()
  if (relativeMs(v) !== null) return v
  if (v.length <= 40 && !Number.isNaN(Date.parse(v))) return v
  return ''
}

/** One "key:value" pair, or null. The key is everything before the first colon. */
export function parseMetaPair(raw: string): string | null {
  const text = raw.trim()
  const at = text.indexOf(':')
  if (at <= 0) return null
  const key = text.slice(0, at).trim()
  const value = text.slice(at + 1).trim()
  if (!key || !value || key.length > 64 || value.length > 128) return null
  return `${key}:${value}`
}

/** "region:us-east team:payments" or comma separated -> valid pairs, plus what was rejected. */
export function parseMetaInput(input: string): { pairs: string[]; invalid: string[] } {
  const pairs: string[] = []
  const invalid: string[] = []
  for (const token of input.split(/[\s,]+/)) {
    if (!token) continue
    const pair = parseMetaPair(token)
    if (!pair) invalid.push(token)
    else if (!pairs.includes(pair) && pairs.length < MAX_META_PAIRS) pairs.push(pair)
  }
  return { pairs, invalid }
}

export function metaToMap(pairs: string[]): Record<string, string> {
  const out: Record<string, string> = {}
  for (const pair of pairs) {
    const at = pair.indexOf(':')
    if (at > 0) out[pair.slice(0, at)] = pair.slice(at + 1)
  }
  return out
}

function queryOf(input: string): string {
  const q = input.indexOf('?')
  if (q >= 0) return input.slice(q + 1)
  // A bare query string ("status=failed"); a hash with no query ("#/jobs") has none.
  return input.startsWith('#') || input.startsWith('/') ? '' : input
}

/** Parses "#/jobs?status=failed&..." (or a bare query string). Never throws. */
export function parseJobsQuery(input: string): JobsFilter {
  const filter = emptyFilter()
  try {
    const params = new URLSearchParams(queryOf(String(input ?? '')))
    const text = (name: string) => (params.get(name) ?? '').slice(0, MAX_TEXT)

    const status = params.get('status') ?? ''
    if ((STATUS_VALUES as readonly string[]).includes(status)) filter.status = status as JobsStatus
    filter.queue = text('queue')
    filter.type = text('type')
    // `search` is what older links used.
    filter.q = text('q') || text('search')
    filter.tenant = text('tenant')
    filter.since = cleanTime(params.get('since'))
    filter.until = cleanTime(params.get('until'))
    for (const raw of params.getAll('meta')) {
      const pair = parseMetaPair(raw)
      if (pair && !filter.meta.includes(pair) && filter.meta.length < MAX_META_PAIRS) filter.meta.push(pair)
    }
    const [key, dir] = (params.get('sort') ?? '').split(':')
    if ((SORT_KEYS as readonly string[]).includes(key)) {
      filter.sort = key as JobsSortKey
      filter.dir = dir === 'asc' ? 'asc' : 'desc'
    }
    const page = Number.parseInt(params.get('page') ?? '', 10)
    filter.page = Number.isFinite(page) && page >= 1 ? Math.min(page, 100_000) : 1
    filter.all = params.get('all') === '1' && !filter.status
  } catch {
    return emptyFilter()
  }
  return filter
}

/** The query string (no leading "?"), non-default fields only, fixed order. */
export function serializeJobsQuery(filter: JobsFilter, options: { page?: boolean } = {}): string {
  const params = new URLSearchParams()
  if (filter.status) params.set('status', filter.status)
  else if (filter.all) params.set('all', '1')
  if (filter.queue) params.set('queue', filter.queue)
  if (filter.type) params.set('type', filter.type)
  if (filter.q) params.set('q', filter.q)
  if (filter.tenant) params.set('tenant', filter.tenant)
  if (filter.since) params.set('since', filter.since)
  if (filter.until) params.set('until', filter.until)
  for (const pair of filter.meta) params.append('meta', pair)
  if (filter.sort) params.set('sort', `${filter.sort}:${filter.dir}`)
  if (options.page !== false && filter.page > 1) params.set('page', String(filter.page))
  return params.toString()
}

export function jobsHash(filter: JobsFilter): string {
  const query = serializeJobsQuery(filter)
  return query ? `#/jobs?${query}` : '#/jobs'
}

/** Same filter, ignoring page: what "selection cleared on filter change" compares. */
export function sameFilter(a: JobsFilter, b: JobsFilter): boolean {
  return serializeJobsQuery(a) === serializeJobsQuery(b)
}

/** ListJobs takes one status; "attention" is the server's failed (which includes dead-lettered). */
export function serverStatus(status: JobsFilter['status']): string {
  return status === 'attention' ? 'failed' : status
}

/** Resolves a relative or absolute bound to an instant, or null. */
export function resolveBound(value: string, now: number): Date | null {
  if (!value) return null
  const ms = relativeMs(value)
  if (ms !== null) return new Date(now - ms)
  const at = Date.parse(value)
  return Number.isNaN(at) ? null : new Date(at)
}

export interface ListJobsQuery {
  status: string
  queue: string
  type: string
  search: string
  tenant: string
  since: Date | null
  until: Date | null
  metaContains: Record<string, string>
  page: number
  limit: number
  sortKey: string
  sortDir: SortDir
}

/** The ListJobs request for a filter, as plain data (the caller wraps the timestamps). */
export function toListQuery(filter: JobsFilter, now: number): ListJobsQuery {
  return {
    status: serverStatus(filter.status),
    queue: filter.queue,
    type: filter.type,
    search: filter.q,
    tenant: filter.tenant,
    since: resolveBound(filter.since, now),
    until: resolveBound(filter.until, now),
    metaContains: metaToMap(filter.meta),
    page: filter.page,
    limit: PAGE_LIMIT,
    // No sort_key until the reader picks one, so the server keeps its per-view default
    // (dead_lettered_at for the dead-letter view, created_at elsewhere).
    sortKey: filter.sort ? SERVER_SORT_KEY[filter.sort] : '',
    sortDir: filter.dir,
  }
}

export function describeBound(kind: 'since' | 'until', value: string): string {
  if (isRelative(value)) return kind === 'since' ? `last ${value}` : `older than ${value}`
  const at = new Date(value)
  const label = Number.isNaN(at.getTime()) ? value : at.toLocaleString([], { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', hour12: false })
  return kind === 'since' ? `since ${label}` : `until ${label}`
}

export interface FilterChip {
  /** Stable id, used as the chip's remove key. */
  id: string
  label: string
  /** What removing the chip changes. */
  clear: Partial<JobsFilter>
}

/** The active-filter chips, in URL order. Sort and page are not filters. */
export function activeChips(filter: JobsFilter): FilterChip[] {
  const chips: FilterChip[] = []
  if (filter.status) chips.push({ id: 'status', label: `status: ${STATUS_LABELS[filter.status]}`, clear: { status: '', all: true } })
  if (filter.queue) chips.push({ id: 'queue', label: `queue: ${filter.queue}`, clear: { queue: '' } })
  if (filter.type) chips.push({ id: 'type', label: `type: ${filter.type}`, clear: { type: '' } })
  if (filter.q) chips.push({ id: 'q', label: `search: ${filter.q}`, clear: { q: '' } })
  if (filter.tenant) chips.push({ id: 'tenant', label: `tenant: ${filter.tenant}`, clear: { tenant: '' } })
  if (filter.since) chips.push({ id: 'since', label: describeBound('since', filter.since), clear: { since: '' } })
  if (filter.until) chips.push({ id: 'until', label: describeBound('until', filter.until), clear: { until: '' } })
  for (const pair of filter.meta) {
    chips.push({ id: `meta:${pair}`, label: `meta ${pair}`, clear: { meta: filter.meta.filter((p) => p !== pair) } })
  }
  return chips
}

/** datetime-local value ("2026-12-04T10:30", local time) -> ISO instant, or '' when it is not a date. */
export function fromLocalInput(value: string): string {
  if (!value) return ''
  const at = new Date(value)
  return Number.isNaN(at.getTime()) ? '' : at.toISOString()
}

/** ISO instant -> datetime-local value, or '' for relative/invalid. */
export function toLocalInput(value: string): string {
  if (!value || isRelative(value)) return ''
  const at = new Date(value)
  if (Number.isNaN(at.getTime())) return ''
  const pad = (n: number) => String(n).padStart(2, '0')
  return `${at.getFullYear()}-${pad(at.getMonth() + 1)}-${pad(at.getDate())}T${pad(at.getHours())}:${pad(at.getMinutes())}`
}
