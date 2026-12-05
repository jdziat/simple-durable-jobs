// Dashboard rules that do not need the DOM. Pure: no Svelte, no clock (callers pass `now`).
//
// The verdict row is built FROM the shell status strip's chips (deriveStatusStrip), never from a
// second set of thresholds: a cell is warn or danger exactly when the strip shows the matching chip,
// so the same fact cannot read amber in the header and neutral on the page.

import { headline } from './payload'
import { OPEN_WORK_NOTE, queueBacklog } from './queuesModel'
import { emptyFilter, jobsHash, type JobsStatus } from './jobsQuery'
import { deriveStatusStrip, FAILURE_RATE_NOTE, failureRatePct, failureRateTitle, formatAge, formatFailureRate, type ChipId, type StatusChip, type StatusHealth } from './statusStrip'
import type { QueueStat, StatsSnapshot } from './stores/stats.svelte'

export type Tone = 'neutral' | 'warn' | 'danger'

export type VerdictId = 'failed' | 'failure-rate' | 'oldest-pending' | 'workers' | 'backlog'

export interface VerdictCell {
  id: VerdictId
  label: string
  /** The figure as shown: "7", "36.8%", "1h59m", "—". */
  value: string
  tone: Tone
  /** A real zero or an absent figure: drawn quiet so a count that matters stands out. */
  quiet: boolean
  href: string
  /** What the number measures, for the tooltip. */
  title: string
  /** Full accessible name; says "stale" when the figures are last-known. */
  name: string
}

export interface Verdict {
  state: 'unavailable' | 'calm' | 'attention' | 'stale'
  headline: string
  /** How long ago the last good read was; 0 unless stale. */
  staleForMs: number
  cells: VerdictCell[]
}

const STATE_HEADLINE: Record<Verdict['state'], string> = {
  unavailable: '',
  calm: 'All clear',
  attention: 'Needs attention',
  stale: 'Data is stale',
}

/** Where a status count leads: the Jobs list filtered to it. One serializer for every link. */
export function statusHref(status: JobsStatus): string {
  return jobsHash({ ...emptyFilter(), status })
}

/** Fleet-wide open work: the same definition as `queueBacklog` (paused jobs excluded, shown on their own). */
export function backlogOf(stats: Pick<StatsSnapshot, 'totalPending' | 'totalRunning' | 'totalRetrying' | 'totalWaiting'>): number {
  return queueBacklog({ pending: stats.totalPending, running: stats.totalRunning, retrying: stats.totalRetrying, waiting: stats.totalWaiting })
}

function count(n: number): string {
  return n.toLocaleString('en-US')
}

/**
 * The queue holding the oldest claimable pending job: the one whose `oldestPendingAt` IS the figure
 * the status strip reports (paused queues are not a backlog anyone must act on, same as the store).
 */
export function oldestPendingQueue(stats: StatsSnapshot | null): { queue: string; at: number } | null {
  if (!stats || stats.oldestPendingAt === null) return null
  const hit = stats.queues.find((q) => !q.isPaused && q.oldestPendingAt === stats.oldestPendingAt)
  return hit ? { queue: hit.name, at: stats.oldestPendingAt } : null
}

export interface VerdictOptions {
  /** Where the oldest-pending cell goes: the pending list of the queue that holds the figure. Never one job. */
  oldestHref?: string
}

export function deriveVerdict(stats: StatsSnapshot | null, now: number, health: StatusHealth, options: VerdictOptions = {}): Verdict {
  const strip = deriveStatusStrip(stats, now, health)
  if (!stats || strip.state === 'unavailable') return { state: 'unavailable', headline: '', staleForMs: 0, cells: [] }

  const stale = strip.state === 'stale'
  const chip = (id: ChipId): StatusChip | undefined => strip.chips.find((c) => c.id === id)
  const tone = (id: ChipId): Tone => chip(id)?.tone ?? 'neutral'
  const note = stale ? ', stale' : ''

  const pct = failureRatePct(stats.totalFailed, stats.totalCompleted, stats.totalCancelled)
  const age = stats.oldestPendingAt !== null ? Math.max(0, now - stats.oldestPendingAt) : null
  const backlog = backlogOf(stats)

  const cells: VerdictCell[] = [
    {
      id: 'failed',
      label: 'Failed',
      value: count(stats.totalFailed),
      tone: tone('failed'),
      quiet: stats.totalFailed === 0,
      href: statusHref('failed'),
      title: `${count(stats.totalFailed)} failed ${stats.totalFailed === 1 ? 'job' : 'jobs'} across all queues, lifetime`,
      name: `${count(stats.totalFailed)} failed${note}. Show failed jobs`,
    },
    {
      id: 'oldest-pending',
      label: 'Oldest pending',
      value: age === null ? '—' : formatAge(age),
      tone: tone('oldest-pending'),
      quiet: age === null,
      href: options.oldestHref ?? '#/queues',
      title: age === null ? 'Nothing is waiting to be claimed.' : 'Oldest claimable pending job across active queues (paused queues excluded). Opens that queue\'s pending jobs.',
      name: age === null ? `Nothing pending${note}` : `Oldest pending job is ${formatAge(age)} old${note}. Show pending jobs`,
    },
    {
      id: 'failure-rate',
      label: 'Fleet fail rate · lifetime',
      value: pct === null ? '—' : formatFailureRate(pct),
      tone: tone('failure-rate'),
      quiet: pct === null || pct === 0,
      href: statusHref('failed'),
      title: chip('failure-rate')?.title ?? (pct === null ? FAILURE_RATE_NOTE : failureRateTitle(stats.totalFailed, stats.totalCompleted + stats.totalFailed + stats.totalCancelled)),
      name: `${pct === null ? 'No finished jobs yet' : `${formatFailureRate(pct)} failure rate`}${note}. Show failed jobs`,
    },
    {
      id: 'workers',
      label: 'Active workers',
      value: count(stats.activeWorkers),
      tone: tone('no-workers'),
      quiet: stats.activeWorkers === 0 && chip('no-workers') === undefined,
      href: '#/queues',
      title: 'Workers currently holding running jobs; idle workers are not counted.',
      name: `${count(stats.activeWorkers)} active workers${note}. Show queues`,
    },
    {
      id: 'backlog',
      label: 'Open work',
      value: count(backlog),
      tone: 'neutral',
      quiet: backlog === 0,
      href: '#/queues',
      title: OPEN_WORK_NOTE,
      name: `${count(backlog)} open work${note}. Show queues`,
    },
  ]

  return {
    state: strip.state,
    headline: STATE_HEADLINE[strip.state],
    staleForMs: strip.state === 'stale' ? strip.staleForMs : 0,
    cells,
  }
}

// ---- status census ---------------------------------------------------------

export interface StatusCell {
  id: JobsStatus
  label: string
  count: number
  href: string
  /** Zero: drawn quiet. */
  quiet: boolean
  /** Failed with a count: the one cell that carries danger. */
  danger: boolean
}

export interface StatusGroup {
  id: 'attention' | 'flight' | 'parked' | 'done'
  label: string
  cells: StatusCell[]
}

/**
 * Every status GetStats counts, in four groups. There is no dead-lettered or scheduled cell: the
 * stats response has no such counters (dead-lettered jobs are inside Failed; a scheduled job is a
 * pending one with a future run time), and a cell that is not a real count would be a made-up one.
 */
export function statusGroups(stats: StatsSnapshot): StatusGroup[] {
  const cell = (id: JobsStatus, label: string, n: number): StatusCell => ({
    id,
    label,
    count: n,
    href: statusHref(id),
    quiet: n === 0,
    danger: id === 'failed' && n > 0,
  })
  return [
    { id: 'attention', label: 'Attention', cells: [cell('failed', 'Failed', stats.totalFailed), cell('retrying', 'Retrying', stats.totalRetrying)] },
    { id: 'flight', label: 'In flight', cells: [cell('running', 'Running', stats.totalRunning), cell('pending', 'Pending', stats.totalPending), cell('waiting', 'Waiting', stats.totalWaiting)] },
    { id: 'parked', label: 'Parked', cells: [cell('paused', 'Paused jobs', stats.totalPaused), cell('cancelled', 'Cancelled', stats.totalCancelled)] },
    { id: 'done', label: 'Done', cells: [cell('completed', 'Completed', stats.totalCompleted)] },
  ]
}

// ---- recent failures -------------------------------------------------------

type Stamp = { toDate?: () => Date }

export interface FailureJob {
  id: string
  type: string
  queue: string
  status: string
  lastError?: string
  deadLetterReason?: string
  createdAt?: Stamp
  completedAt?: Stamp
  deadLetteredAt?: Stamp
}

export interface FailureRow {
  id: string
  type: string
  queue: string
  /** First line of the error, bounded; '' when none was recorded. */
  reason: string
  deadLettered: boolean
  /** When it failed (dead-lettered, else finished, else created). */
  at: Date | null
  href: string
}

export const FAILURE_ROWS = 5

function stamp(value: Stamp | undefined): Date | null {
  if (!value?.toDate) return null
  const date = value.toDate()
  return Number.isNaN(date.getTime()) ? null : date
}

export function toFailureRow(job: FailureJob): FailureRow {
  return {
    id: job.id,
    type: job.type || 'job',
    queue: job.queue,
    reason: headline(job.lastError || job.deadLetterReason || '', 120),
    deadLettered: !!stamp(job.deadLetteredAt),
    at: stamp(job.deadLetteredAt) ?? stamp(job.completedAt) ?? stamp(job.createdAt),
    href: `#/jobs/${encodeURIComponent(job.id)}`,
  }
}

/**
 * The server's order, cut to `rows`. The page asks ListJobs for status=failed sorted by completed_at
 * DESC, which is "when it failed": both terminal paths set it (storage Fail's terminal branch and the
 * dead-letter transaction write completed_at, dead-lettered jobs are failed jobs), and status=failed
 * excludes every row that could have a NULL. So the NULLs-first-on-PostgreSQL trap cannot reach this
 * query; a failed row with no completed_at would only be a hand-edited or pre-migration one. On SQLite
 * the order is by wall-face text (the accepted residual in gorm_ui.go jobSortOrder), the same as every
 * other sorted list.
 */
export function recentFailures(jobs: readonly FailureJob[], rows = FAILURE_ROWS): FailureRow[] {
  return jobs.slice(0, rows).map(toFailureRow)
}

// ---- throughput and queues -------------------------------------------------

const PERIOD_MINUTES: Record<string, number> = { '1h': 60, '24h': 1440, '7d': 10080, '30d': 43200 }

/** Finished jobs per minute over the whole period; 0 for an unknown period rather than a divide by nothing. */
export function throughputPerMinute(series: { completed: number[]; failed: number[] }, period: string): number {
  const minutes = PERIOD_MINUTES[period]
  if (!minutes) return 0
  const total = series.completed.reduce((sum, n) => sum + n, 0) + series.failed.reduce((sum, n) => sum + n, 0)
  return total / minutes
}

export function formatThroughput(value: number): string {
  return value >= 10 ? value.toFixed(1) : value.toFixed(2)
}

export { queueBacklog }

/** Highest live backlog first, then most failures, then name. */
export function topQueues(queues: readonly QueueStat[], n = 5): QueueStat[] {
  return queues
    .slice()
    .sort((a, b) => queueBacklog(b) - queueBacklog(a) || b.failed - a.failed || a.name.localeCompare(b.name))
    .slice(0, n)
}
