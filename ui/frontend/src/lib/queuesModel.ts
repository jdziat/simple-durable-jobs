// Queues page rules that do not need the DOM. Pure: no Svelte, no clock (callers pass `now`).

import { ageHeatLevel, type AgeHeatLevel } from './ageHeat'
import { emptyFilter, jobsHash, type JobsStatus } from './jobsQuery'
import { failRateLevel, failureRatePct, formatFailureRate, type FailRateLevel } from './statusStrip'

/** The most ids one bulk RPC accepts (ui/service.go maxBulkJobIDs). */
export const MAX_RETRY_ALL = 1000
/** ListJobs returns at most this many rows per call. */
export const LIST_PAGE = 100

export interface QueueRow {
  name: string
  pending: number
  running: number
  completed: number
  failed: number
  paused: number
  retrying: number
  waiting: number
  cancelled: number
  total: number
  isPaused: boolean
  /** Epoch ms of the oldest claimable pending job, or null. */
  oldestPendingAt: number | null
}

type Stamp = { toDate?: () => Date }

export interface ProtoQueue {
  name: string
  pending?: unknown
  running?: unknown
  completed?: unknown
  failed?: unknown
  paused?: unknown
  retrying?: unknown
  waiting?: unknown
  cancelled?: unknown
  isPaused?: boolean
  oldestPendingAt?: Stamp
}

function num(value: unknown): number {
  const n = Number(value ?? 0)
  return Number.isFinite(n) ? n : 0
}

export function toQueueRow(q: ProtoQueue): QueueRow {
  const pending = num(q.pending)
  const running = num(q.running)
  const completed = num(q.completed)
  const failed = num(q.failed)
  const paused = num(q.paused)
  const retrying = num(q.retrying)
  const waiting = num(q.waiting)
  const cancelled = num(q.cancelled)
  const at = q.oldestPendingAt?.toDate?.().getTime()
  return {
    name: q.name,
    pending,
    running,
    completed,
    failed,
    paused,
    retrying,
    waiting,
    cancelled,
    total: pending + running + completed + failed + paused + retrying + waiting + cancelled,
    isPaused: !!q.isPaused,
    oldestPendingAt: at !== undefined && Number.isFinite(at) ? at : null,
  }
}

/** The tooltip for every "Open work" figure: the exact composition, and that running jobs are in it. */
export const OPEN_WORK_NOTE = 'Open work: pending + running + retrying + waiting jobs. Running jobs are included, so this is not only what is waiting. Paused jobs are counted separately (Paused jobs).'

/** The tooltip for every "Paused jobs" figure: parked on purpose, so they are not part of Open work. */
export const PAUSED_JOBS_NOTE = 'Paused jobs: jobs someone paused. They are parked on purpose, so they are not in Open work. (Distinct from a paused queue.)'

/**
 * OPEN WORK (it was labelled "backlog", which reads as waiting-only), defined once: work that is not finished
 * and not failed, and not parked on purpose: pending + running + retrying + waiting jobs. PAUSED jobs are excluded and
 * shown on their own (they used to be inside it, so 13 open work sat beside 6 pending + 5 running and did not add up).
 * The Dashboard's header figure (`backlogOf`), its Top queues table and the Queues table all call this, so the
 * same queue never shows two backlogs and the parts add up on sight.
 */
export function queueBacklog(q: Pick<QueueRow, 'pending' | 'running' | 'retrying' | 'waiting'>): number {
  return q.pending + q.running + q.retrying + q.waiting
}

/** "4 pending + 4 running + 0 retrying + 0 waiting": the sum behind an Open work figure, for its tooltip. */
export function openWorkParts(q: Pick<QueueRow, 'pending' | 'running' | 'retrying' | 'waiting'>): string {
  return `${q.pending} pending + ${q.running} running + ${q.retrying} retrying + ${q.waiting} waiting`
}

/** Failed share of this queue's finished jobs (the same definition the status strip uses), or null. */
export function queueFailureRate(row: Pick<QueueRow, 'failed' | 'completed' | 'cancelled'>): number | null {
  return failureRatePct(row.failed, row.completed, row.cancelled)
}

/** Severity of this queue's lifetime failure rate: the same thresholds as the header chip and the Dashboard card. */
export function queueRateLevel(row: Pick<QueueRow, 'failed' | 'completed' | 'cancelled'>): FailRateLevel {
  return failRateLevel(queueFailureRate(row))
}

export function rateText(row: Pick<QueueRow, 'failed' | 'completed' | 'cancelled'>): string {
  const pct = queueFailureRate(row)
  return pct === null ? '—' : formatFailureRate(pct)
}

/** "7 / 15": failed over finished, so the denominator is visible without a hover; '' when nothing has finished. */
export function rateFraction(row: Pick<QueueRow, 'failed' | 'completed' | 'cancelled'>): string {
  const finished = row.failed + row.completed + row.cancelled
  return finished > 0 ? `${row.failed.toLocaleString('en-US')} / ${finished.toLocaleString('en-US')}` : ''
}

/**
 * Heat of the oldest pending job on a queue: the shared pending thresholds (ageHeat.ts). A PAUSED queue
 * heats too: the status strip leaves it out of its fleet-wide "oldest pending" (pausing is a decision),
 * but on the queue's own row an old backlog behind a pause is exactly what someone must see.
 */
export function queueAgeLevel(row: Pick<QueueRow, 'oldestPendingAt'>, now: number): AgeHeatLevel {
  if (row.oldestPendingAt === null) return 'neutral'
  return ageHeatLevel(Math.max(0, Math.floor((now - row.oldestPendingAt) / 1000)))
}

/**
 * A PAUSED QUEUE that still holds work nobody will claim: its open work (pending, retrying, waiting) piles up.
 * Explicitly about the queue's pause flag and its open work, never about paused JOBS (those are parked on
 * purpose and are not open work).
 */
export function pausedBacklogGrowing(row: Pick<QueueRow, 'isPaused' | 'pending' | 'running' | 'retrying' | 'waiting'>): boolean {
  return row.isPaused && row.pending + row.retrying + row.waiting > 0
}

// ---- the Mix bar -----------------------------------------------------------

export interface MixSegment {
  id: JobsStatus
  label: string
  count: number
}

// Attention first, then in flight, parked, done: the same grouping as the Dashboard census.
const MIX_ORDER: [JobsStatus, string, keyof QueueRow][] = [
  ['failed', 'failed', 'failed'],
  ['retrying', 'retrying', 'retrying'],
  ['running', 'running', 'running'],
  ['pending', 'pending', 'pending'],
  ['waiting', 'waiting', 'waiting'],
  ['paused', 'paused', 'paused'],
  ['cancelled', 'cancelled', 'cancelled'],
  ['completed', 'completed', 'completed'],
]

/** What the Mix bar's colours and patterns mean, for its key: every status with its pattern named, so the key is not colour alone. */
export const MIX_KEY: { id: JobsStatus; label: string; pattern: string }[] = MIX_ORDER.map(([id, label]) => ({ id, label, pattern: id === 'failed' ? 'hatched' : 'solid' }))

/** Non-empty statuses of a queue, in triage order. A snapshot of counts, not a time series. */
export function mixSegments(row: QueueRow): MixSegment[] {
  return MIX_ORDER.map(([id, label, key]) => ({ id, label, count: row[key] as number })).filter((s) => s.count > 0)
}

/** "3 failed, 12 pending, 40 completed" or "No jobs": the bar's accessible name and tooltip. */
export function mixLabel(row: QueueRow): string {
  const segments = mixSegments(row)
  return segments.length === 0 ? 'No jobs' : segments.map((s) => `${s.count.toLocaleString('en-US')} ${s.label}`).join(', ')
}

// ---- sort, filter, URL -----------------------------------------------------

export type QueueSortKey = 'attention' | 'name' | 'backlog' | 'pending' | 'running' | 'paused' | 'failed' | 'rate' | 'oldest' | 'total'
export type SortDir = 'asc' | 'desc'

export const SORT_OPTIONS: { value: QueueSortKey; label: string }[] = [
  { value: 'attention', label: 'Needs attention first' },
  { value: 'name', label: 'Name' },
  { value: 'backlog', label: 'Most open work' },
  { value: 'pending', label: 'Most pending' },
  { value: 'running', label: 'Most running' },
  { value: 'paused', label: 'Most paused jobs' },
  { value: 'failed', label: 'Most failed' },
  { value: 'rate', label: 'Highest failure rate' },
  { value: 'oldest', label: 'Oldest pending' },
  { value: 'total', label: 'Most jobs' },
]

const SORT_KEYS = SORT_OPTIONS.map((o) => o.value)

/**
 * The phone Select's choices as key:dir pairs (each key in its natural direction), plus the applied pair when it
 * is not one of them (a header click can reverse a column), so the Select can always show what is applied.
 */
export function sortSelect(view: Pick<QueuesView, 'sort' | 'dir'>): { value: string; options: { value: string; label: string }[] } {
  const base = SORT_OPTIONS.map((o) => ({ value: `${o.value}:${o.value === 'attention' ? 'desc' : defaultDir(o.value)}`, label: o.label }))
  const value = `${view.sort}:${view.sort === 'attention' ? 'desc' : view.dir}`
  if (base.some((o) => o.value === value)) return { value, options: base }
  const label = SORT_OPTIONS.find((o) => o.value === view.sort)?.label ?? view.sort
  return { value, options: [...base, { value, label: `${label}, ${view.dir === 'asc' ? 'ascending' : 'descending'}` }] }
}

/** The direction a key opens in: names read A to Z, every count reads largest first. */
export function defaultDir(key: QueueSortKey): SortDir {
  return key === 'name' ? 'asc' : 'desc'
}

export interface QueuesView {
  q: string
  sort: QueueSortKey
  dir: SortDir
}

export const DEFAULT_VIEW: QueuesView = { q: '', sort: 'attention', dir: 'desc' }

/** `#/queues?q=emails&sort=failed:desc` (or a bare query string). Never throws. */
export function parseQueuesQuery(input: string): QueuesView {
  const view = { ...DEFAULT_VIEW }
  try {
    const at = String(input ?? '').indexOf('?')
    const params = new URLSearchParams(at >= 0 ? String(input).slice(at + 1) : '')
    view.q = (params.get('q') ?? '').slice(0, 256)
    const [key, dir] = (params.get('sort') ?? '').split(':')
    if ((SORT_KEYS as string[]).includes(key)) {
      view.sort = key as QueueSortKey
      view.dir = key === 'attention' ? 'desc' : dir === 'asc' || dir === 'desc' ? dir : defaultDir(view.sort)
    }
  } catch {
    return { ...DEFAULT_VIEW }
  }
  return view
}

/** Non-default fields only, fixed order: the same view always writes the same URL. */
export function queuesHash(view: QueuesView): string {
  const params = new URLSearchParams()
  if (view.q) params.set('q', view.q)
  if (view.sort !== 'attention') params.set('sort', `${view.sort}:${view.dir}`)
  const query = params.toString()
  return query ? `#/queues?${query}` : '#/queues'
}

export function filterQueues(rows: readonly QueueRow[], q: string): QueueRow[] {
  const needle = q.trim().toLowerCase()
  return needle === '' ? rows.slice() : rows.filter((r) => r.name.toLowerCase().includes(needle))
}

function age(row: QueueRow, now: number): number {
  return row.oldestPendingAt === null ? -1 : now - row.oldestPendingAt
}

/** Rows with a rate sort by it; queues with nothing finished sort as 0, below any real failure. */
function rate(row: QueueRow): number {
  return queueFailureRate(row) ?? 0
}

const LEVEL_RANK: Record<AgeHeatLevel, number> = { danger: 2, warn: 1, neutral: 0 }

export function sortQueues(rows: readonly QueueRow[], key: QueueSortKey, dir: SortDir, now: number): QueueRow[] {
  const sign = dir === 'asc' ? 1 : -1
  const byName = (a: QueueRow, b: QueueRow) => a.name.localeCompare(b.name)
  const compare = (a: QueueRow, b: QueueRow): number => {
    switch (key) {
      case 'name': return sign * byName(a, b)
      case 'backlog': return sign * (queueBacklog(a) - queueBacklog(b)) || byName(a, b)
      case 'pending': return sign * (a.pending - b.pending) || byName(a, b)
      case 'running': return sign * (a.running - b.running) || byName(a, b)
      case 'paused': return sign * (a.paused - b.paused) || byName(a, b)
      case 'failed': return sign * (a.failed - b.failed) || byName(a, b)
      case 'total': return sign * (a.total - b.total) || byName(a, b)
      case 'rate': return sign * (rate(a) - rate(b)) || byName(a, b)
      case 'oldest': return sign * (age(a, now) - age(b, now)) || byName(a, b)
      case 'attention':
        // Failing first, then the latest-running work, then paused (a decision someone made), then name.
        return (
          b.failed - a.failed ||
          LEVEL_RANK[queueAgeLevel(b, now)] - LEVEL_RANK[queueAgeLevel(a, now)] ||
          Number(b.isPaused) - Number(a.isPaused) ||
          byName(a, b)
        )
    }
  }
  return rows.slice().sort(compare)
}

/** aria-sort for a column header: only the active column says anything. */
export function ariaSortFor(column: QueueSortKey, view: Pick<QueuesView, 'sort' | 'dir'>): 'ascending' | 'descending' | 'none' {
  if (view.sort !== column || column === 'attention') return 'none'
  return view.dir === 'asc' ? 'ascending' : 'descending'
}

/** Click on a header: the same column flips direction, a new column opens in its natural direction. */
export function nextSort(view: Pick<QueuesView, 'sort' | 'dir'>, column: QueueSortKey): Pick<QueuesView, 'sort' | 'dir'> {
  if (view.sort === column) return { sort: column, dir: view.dir === 'asc' ? 'desc' : 'asc' }
  return { sort: column, dir: defaultDir(column) }
}

export interface QueueTotals {
  pending: number
  running: number
  completed: number
  failed: number
  paused: number
  retrying: number
  waiting: number
  cancelled: number
  total: number
}

export function totalsOf(rows: readonly QueueRow[]): QueueTotals {
  const sum: QueueTotals = { pending: 0, running: 0, completed: 0, failed: 0, paused: 0, retrying: 0, waiting: 0, cancelled: 0, total: 0 }
  for (const r of rows) {
    sum.pending += r.pending
    sum.running += r.running
    sum.completed += r.completed
    sum.failed += r.failed
    sum.paused += r.paused
    sum.retrying += r.retrying
    sum.waiting += r.waiting
    sum.cancelled += r.cancelled
    sum.total += r.total
  }
  return sum
}

// ---- links -----------------------------------------------------------------

/** The Jobs list for one queue, optionally narrowed to a status. One serializer, so a link never drifts. */
export function queueJobsHref(queue: string, status: '' | JobsStatus = ''): string {
  return jobsHash({ ...emptyFilter(), queue, status })
}

// ---- retry every failed job on a queue ------------------------------------

/** Whether "Retry failed" can be offered for a queue, and if not, why (shown as the item's hint). */
export function retryAllAvailability(failed: number): { ok: boolean; reason: string } {
  if (failed <= 0) return { ok: false, reason: 'Nothing has failed on this queue.' }
  if (failed > MAX_RETRY_ALL) {
    return { ok: false, reason: `More than ${MAX_RETRY_ALL.toLocaleString('en-US')} failed jobs: open them in the Jobs list and retry in batches.` }
  }
  return { ok: true, reason: '' }
}

/** Pages of ListJobs needed to read `failed` jobs, never more than the bulk cap needs. */
export function pagesFor(expected: number): number {
  return Math.max(1, Math.min(Math.ceil(expected / LIST_PAGE), Math.ceil(MAX_RETRY_ALL / LIST_PAGE)))
}

export interface RetryPlan {
  ids: string[]
  failed: number
  deadLettered: number
}

/** Builds the plan from the jobs read: ids, and how many of them are dead-lettered. Dedupes across pages. */
export function planRetry(jobs: readonly { id: string; deadLetteredAt: unknown }[]): RetryPlan {
  const seen = new Map<string, boolean>()
  for (const job of jobs) if (!seen.has(job.id)) seen.set(job.id, !!job.deadLetteredAt)
  const ids = [...seen.keys()].slice(0, MAX_RETRY_ALL)
  const deadLettered = ids.filter((id) => seen.get(id)).length
  return { ids, failed: ids.length - deadLettered, deadLettered }
}

/** The one-line scope the retry confirm names: "5 failed jobs in "emails" (2 dead-lettered)". */
export function retryScope(queue: string, plan: Pick<RetryPlan, 'ids' | 'deadLettered'>): string {
  const n = plan.ids.length
  const dead = plan.deadLettered > 0 ? ` (${plan.deadLettered} dead-lettered)` : ''
  return `${n} failed ${n === 1 ? 'job' : 'jobs'} in "${queue}"${dead}`
}

// ---- confirm copy (pure, so the typed word and the disclosures are pinned by unit tests) -------------

/** The word typed to confirm a queue-wide retry: the same as the Jobs bulk retry and the job Requeue. */
export const RETRY_CONFIRM_WORD = 'REQUEUE'

export interface ConfirmCopy {
  title: string
  body: string
  /** One neutral line naming what the act touches. */
  scope: string
  confirmWord: string
  confirmLabel: string
}

export function retryConfirmCopy(queue: string, plan: Pick<RetryPlan, 'ids' | 'deadLettered'>): ConfirmCopy {
  return {
    title: `Retry failed jobs in "${queue}"`,
    body:
      'Each job restarts from the beginning: its saved checkpoints are cleared, so every step runs again, including steps that already succeeded and anything with an external side effect (a charge, an email). Jobs that are no longer failed are skipped and reported.',
    scope: `${retryScope(queue, plan)}. Read just now; jobs that fail after this are not included.`,
    confirmWord: RETRY_CONFIRM_WORD,
    confirmLabel: `Retry ${plan.ids.length}`,
  }
}

/**
 * The purge dialog's extra disclosures. "Failed" includes dead-lettered jobs (the server's failed
 * filter matches both), and the count is as of the last refresh: it can change before the purge runs.
 */
export function purgeScope(status: 'failed' | 'completed', count: number): string {
  const upTo = `Up to ${count.toLocaleString('en-US')} ${status} ${count === 1 ? 'job' : 'jobs'}`
  return status === 'failed'
    ? `${upTo}, dead-lettered ones included. The count is as of the last refresh and can change before the purge runs.`
    : `${upTo}. The count is as of the last refresh and can change before the purge runs.`
}

/** What the toast says when a queue-wide retry did not finish cleanly. The server loops over the ids one by one. */
export function retryFailureMessage(queue: string, count: number, error: string, timeoutSec: number): string {
  const timedOut = /timeout|aborted|deadline|cancel/i.test(error)
  const why = timedOut ? `took longer than ${timeoutSec}s` : error ? `failed: ${error}` : 'failed'
  const maybe = count === 1 ? 'The job may have been retried' : `Some of the ${count} jobs may have been retried`
  return `Retry on "${queue}" ${why}. ${maybe}; the list was refreshed.`
}
