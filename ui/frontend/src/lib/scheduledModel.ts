// Scheduled page rules that do not need the DOM. Pure: no Svelte, no clock (callers pass `now`).

import { emptyFilter, jobsHash } from './jobsQuery'

export type Health = 'ok' | 'overdue' | 'never'

type Stamp = { toDate?: () => Date }

export interface ProtoSchedule {
  name: string
  schedule: string
  queue: string
  nextRun?: Stamp
  lastRun?: Stamp
  overdue: boolean
  missedFires: unknown
  expectedLastRun?: Stamp
  neverFires: boolean
}

export interface ScheduleRow {
  name: string
  schedule: string
  queue: string
  /** Epoch ms, or null when the schedule has no future boundary. */
  nextRun: number | null
  /** Epoch ms of the last fire the server recorded, or null when it has not fired. */
  lastRun: number | null
  expectedLastRun: number | null
  missedFires: number
  health: Health
}

function ms(value: Stamp | undefined): number | null {
  const at = value?.toDate?.().getTime()
  return at !== undefined && Number.isFinite(at) ? at : null
}

/** never_fires wins over overdue: a schedule with no future boundary has nothing that "should have fired". */
export function healthOf(s: Pick<ProtoSchedule, 'overdue' | 'neverFires'>): Health {
  if (s.neverFires) return 'never'
  return s.overdue ? 'overdue' : 'ok'
}

export function toScheduleRow(s: ProtoSchedule): ScheduleRow {
  return {
    name: s.name,
    schedule: s.schedule,
    queue: s.queue,
    nextRun: ms(s.nextRun),
    lastRun: ms(s.lastRun),
    expectedLastRun: ms(s.expectedLastRun),
    missedFires: Number(s.missedFires ?? 0) || 0,
    health: healthOf(s),
  }
}

export const HEALTH_LABEL: Record<Health, string> = { ok: 'On track', overdue: 'Overdue', never: 'Never fires' }

/** "On track", "Overdue", "Overdue · 3 missed", "Never fires". */
export function healthText(row: Pick<ScheduleRow, 'health' | 'missedFires'>): string {
  if (row.health === 'overdue' && row.missedFires > 0) return `Overdue · ${row.missedFires} missed`
  return HEALTH_LABEL[row.health]
}

export type Tone = 'neutral' | 'warn' | 'danger'

/** Never fires is a configuration fault (danger); overdue is a scheduler that stopped advancing (warn). */
export function healthTone(health: Health): Tone {
  return health === 'never' ? 'danger' : health === 'overdue' ? 'warn' : 'neutral'
}

/** Why a schedule is not healthy, for the tooltip; undefined when it is. */
export function healthTitle(row: ScheduleRow, absolute: (ms: number) => string): string | undefined {
  if (row.health === 'never') {
    return 'This schedule has no future boundary: the expression can never match. The worker skips it permanently; it is not a worker fault.'
  }
  if (row.health !== 'overdue') return undefined
  const expected = row.expectedLastRun !== null ? `Expected ${absolute(row.expectedLastRun)} · ` : ''
  return `${expected}${row.missedFires} missed: the scheduler or worker may not be running`
}

function span(ms: number): string {
  const abs = Math.max(0, Math.floor(ms / 1000))
  const days = Math.floor(abs / 86400)
  if (days > 0) return `${days}d`
  const hours = Math.floor(abs / 3600)
  const minutes = Math.floor((abs % 3600) / 60)
  const seconds = abs % 60
  if (hours > 0) return `${hours}h${minutes}m`
  if (minutes > 0) return `${minutes}m${seconds}s`
  return `${seconds}s`
}

/**
 * "in 4m59s", or "due now" at and after the boundary. The server's next run only moves on the
 * next poll (5s), so a boundary that has passed must say so instead of counting "in 0s" forever.
 */
export function countdownText(nextRun: number | null, now: number): string {
  if (nextRun === null) return '—'
  return nextRun <= now ? 'due now' : `in ${span(nextRun - now)}`
}

/**
 * The Next run cell. An OVERDUE schedule has a next run that is merely the next boundary after the ones it missed
 * ("in 22m" would read as healthy), so it says what it owes instead: "due 00:20 (3 missed)", the boundary that
 * should have fired. Healthy schedules count down; a schedule with no future boundary is a dash.
 */
export function nextRunLabel(row: Pick<ScheduleRow, 'health' | 'nextRun' | 'expectedLastRun' | 'missedFires'>, now: number, hm: (ms: number) => string, absolute: (ms: number) => string): string {
  if (row.health === 'overdue') {
    const due = row.expectedLastRun ?? row.nextRun
    return due === null ? 'overdue' : `due ${hm(due)}${row.missedFires > 0 ? ` (${row.missedFires} missed)` : ''}`
  }
  if (row.nextRun === null) return '—'
  return `${countdownText(row.nextRun, now)} · ${absolute(row.nextRun)}`
}

/** "4m59s ago" for a recorded last fire, "never run" when it has not fired (a dash would read as missing data). */
export function lastRunText(lastRun: number | null, now: number): string {
  return lastRun === null ? 'never run' : `${span(now - lastRun)} ago`
}

/** The Last run column is only worth its width when the API has a last run for at least one schedule. */
export function hasAnyLastRun(rows: readonly Pick<ScheduleRow, 'lastRun'>[]): boolean {
  return rows.some((r) => r.lastRun !== null)
}

/**
 * The Jobs list for what a schedule enqueued. A schedule's name IS the job type it enqueues (Queue.Schedule
 * registers the handler by that name and every fire enqueues a job of that type), and the queue is the
 * schedule's own, so type + queue is exact, with no guess in it.
 */
export function scheduleJobsHref(row: Pick<ScheduleRow, 'name' | 'queue'>): string {
  return jobsHash({ ...emptyFilter(), type: row.name, queue: row.queue, all: true })
}

/**
 * The next-run boundaries that have passed and have not been refreshed for yet. The page refreshes
 * once per boundary so "due now" resolves to the new next run within a request, not a poll.
 */
export function newlyDue(rows: readonly ScheduleRow[], now: number, seen: ReadonlySet<string>): string[] {
  return rows.filter((r) => r.nextRun !== null && r.nextRun <= now && !seen.has(boundaryKey(r))).map(boundaryKey)
}

export function boundaryKey(row: Pick<ScheduleRow, 'name' | 'nextRun'>): string {
  return `${row.name}@${row.nextRun}`
}

// ---- filter, sort, URL -----------------------------------------------------

export type ScheduleSortKey = 'name' | 'schedule' | 'queue' | 'nextRun' | 'lastRun' | 'health'
export type SortDir = 'asc' | 'desc'
export type HealthFilter = '' | 'attention'

export const SORT_KEYS: ScheduleSortKey[] = ['name', 'schedule', 'queue', 'nextRun', 'lastRun', 'health']

export interface ScheduledView {
  name: string
  queue: string
  /** '' shows every schedule; 'attention' shows overdue and never-fires ones. */
  health: HealthFilter
  sort: ScheduleSortKey
  dir: SortDir
}

export const DEFAULT_VIEW: ScheduledView = { name: '', queue: '', health: '', sort: 'nextRun', dir: 'asc' }

export function parseScheduledQuery(input: string): ScheduledView {
  const view = { ...DEFAULT_VIEW }
  try {
    const text = String(input ?? '')
    const at = text.indexOf('?')
    const params = new URLSearchParams(at >= 0 ? text.slice(at + 1) : '')
    view.name = (params.get('name') ?? '').slice(0, 256)
    view.queue = (params.get('queue') ?? '').slice(0, 256)
    view.health = params.get('health') === 'attention' ? 'attention' : ''
    const [key, dir] = (params.get('sort') ?? '').split(':')
    if ((SORT_KEYS as string[]).includes(key)) {
      view.sort = key as ScheduleSortKey
      view.dir = dir === 'desc' ? 'desc' : 'asc'
    }
  } catch {
    return { ...DEFAULT_VIEW }
  }
  return view
}

export function scheduledHash(view: ScheduledView): string {
  const params = new URLSearchParams()
  if (view.name) params.set('name', view.name)
  if (view.queue) params.set('queue', view.queue)
  if (view.health) params.set('health', view.health)
  if (view.sort !== DEFAULT_VIEW.sort || view.dir !== DEFAULT_VIEW.dir) params.set('sort', `${view.sort}:${view.dir}`)
  const query = params.toString()
  return query ? `#/scheduled?${query}` : '#/scheduled'
}

export function filterSchedules(rows: readonly ScheduleRow[], view: Pick<ScheduledView, 'name' | 'queue' | 'health'>): ScheduleRow[] {
  const name = view.name.trim().toLowerCase()
  const queue = view.queue.trim().toLowerCase()
  return rows.filter((r) => {
    if (name && !r.name.toLowerCase().includes(name)) return false
    if (queue && !r.queue.toLowerCase().includes(queue)) return false
    if (view.health === 'attention' && r.health === 'ok') return false
    return true
  })
}

const HEALTH_RANK: Record<Health, number> = { never: 0, overdue: 1, ok: 2 }

function value(row: ScheduleRow, key: ScheduleSortKey): string | number | null {
  switch (key) {
    case 'nextRun': return row.nextRun
    case 'lastRun': return row.lastRun
    case 'health': return HEALTH_RANK[row.health]
    default: return row[key]
  }
}

/** Rows with no value for the key (never fired, no future run) always sort last, in either direction. */
export function sortSchedules(rows: readonly ScheduleRow[], key: ScheduleSortKey, dir: SortDir): ScheduleRow[] {
  const sign = dir === 'asc' ? 1 : -1
  return rows.slice().sort((a, b) => {
    const av = value(a, key)
    const bv = value(b, key)
    if (av === null && bv === null) return a.name.localeCompare(b.name)
    if (av === null) return 1
    if (bv === null) return -1
    const cmp = typeof av === 'string' && typeof bv === 'string' ? av.localeCompare(bv) : Number(av) - Number(bv)
    return sign * cmp || a.name.localeCompare(b.name)
  })
}

const COLUMN_WORDS: Record<ScheduleSortKey, string> = { name: 'Name', schedule: 'Cron', queue: 'Queue', nextRun: 'Next run', lastRun: 'Last run', health: 'Health' }

/** The phone Select's choices. key:dir pairs. */
export const SORT_CHOICES: { value: string; label: string }[] = [
  { value: 'nextRun:asc', label: 'Next run, soonest' },
  { value: 'health:asc', label: 'Needs attention first' },
  { value: 'name:asc', label: 'Name' },
  { value: 'queue:asc', label: 'Queue' },
  { value: 'lastRun:desc', label: 'Last run, latest' },
]

/**
 * The Select must be able to REPRESENT whatever sort is applied, however it was chosen (a header click on the
 * desktop layout, a pasted link, a resized window): a sort the options do not list would show the wrong choice
 * selected. So the applied pair is added as an extra option when it is not one of the standard choices.
 */
export function sortSelect(view: Pick<ScheduledView, 'sort' | 'dir'>): { value: string; options: { value: string; label: string }[] } {
  const value = `${view.sort}:${view.dir}`
  if (SORT_CHOICES.some((o) => o.value === value)) return { value, options: SORT_CHOICES }
  return { value, options: [...SORT_CHOICES, { value, label: `${COLUMN_WORDS[view.sort]}, ${view.dir === 'asc' ? 'ascending' : 'descending'}` }] }
}

export function ariaSortFor(column: ScheduleSortKey, view: Pick<ScheduledView, 'sort' | 'dir'>): 'ascending' | 'descending' | 'none' {
  if (view.sort !== column) return 'none'
  return view.dir === 'asc' ? 'ascending' : 'descending'
}

export function nextSort(view: Pick<ScheduledView, 'sort' | 'dir'>, column: ScheduleSortKey): Pick<ScheduledView, 'sort' | 'dir'> {
  return view.sort === column ? { sort: column, dir: view.dir === 'asc' ? 'desc' : 'asc' } : { sort: column, dir: 'asc' }
}
