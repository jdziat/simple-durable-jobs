// Row model and per-row decisions for the Jobs page. Pure.

import { ageRuleFor, type AgeRule } from './ageHeat'

type TimeValue = Date | null

export type JobItem = {
  id: string
  type: string
  queue: string
  status: string
  attempt: number
  maxRetries: number
  createdAt: TimeValue
  startedAt: TimeValue
  completedAt: TimeValue
  deadLetteredAt: TimeValue
  lastError: string
}

type ProtoJobLike = {
  id: string
  type: string
  queue: string
  status: string
  attempt: number
  maxRetries: number
  createdAt?: { toDate?: () => Date }
  startedAt?: { toDate?: () => Date }
  completedAt?: { toDate?: () => Date }
  deadLetteredAt?: { toDate?: () => Date }
  lastError?: string
}

function toDate(value: { toDate?: () => Date } | undefined): Date | null {
  if (!value?.toDate) return null
  const date = value.toDate()
  return Number.isNaN(date.getTime()) ? null : date
}

export function mapJob(j: ProtoJobLike): JobItem {
  return {
    id: j.id,
    type: j.type,
    queue: j.queue,
    status: j.status,
    attempt: j.attempt,
    maxRetries: j.maxRetries,
    createdAt: toDate(j.createdAt),
    startedAt: toDate(j.startedAt),
    completedAt: toDate(j.completedAt),
    deadLetteredAt: toDate(j.deadLetteredAt),
    lastError: j.lastError || '',
  }
}

export function displayStatus(job: Pick<JobItem, 'status' | 'deadLetteredAt'>): string {
  return job.deadLetteredAt ? 'dead-lettered' : job.status
}

export function isFailedStatus(job: Pick<JobItem, 'status' | 'deadLetteredAt'>): boolean {
  const status = displayStatus(job)
  return status === 'failed' || status === 'dead-lettered'
}

export type RowAction = 'requeue' | 'retry' | 'pause' | 'resume' | 'cancel' | 'delete'

/** The one action a row offers inline, or null. Everything else lives in the overflow menu. */
export function primaryAction(job: Pick<JobItem, 'status' | 'deadLetteredAt'>): RowAction | null {
  if (job.deadLetteredAt) return 'requeue'
  switch (job.status) {
    case 'failed': return 'retry'
    case 'pending':
    case 'running': return 'pause'
    case 'paused': return 'resume'
    default: return null
  }
}

/** Overflow menu entries: every action the row supports except its primary one. */
export function overflowActions(job: Pick<JobItem, 'status' | 'deadLetteredAt'>): RowAction[] {
  const actions: RowAction[] = []
  if (job.status === 'running') actions.push('cancel')
  actions.push('delete')
  return actions
}

export { RUNNING_DANGER_AFTER_SEC, RUNNING_WARN_AFTER_SEC } from './ageHeat'

/** The age rule for a row (thresholds and wording live in ageHeat.ts). */
export function ageThresholds(job: Pick<JobItem, 'status' | 'deadLetteredAt'>): AgeRule {
  return ageRuleFor(displayStatus(job))
}

/** Age is colour-coded only while it still matters: a finished job's age is not an alarm. */
export function ageIsLive(job: Pick<JobItem, 'status' | 'deadLetteredAt'>): boolean {
  const status = displayStatus(job)
  return status === 'pending' || status === 'running'
}

export function shortId(id: string): string {
  return id.slice(0, 8)
}

/**
 * Ids in a list must tell apart: seeded and time-ordered ids share their first characters,
 * so show the head and the tail ("0194…c3a1"). The full id is always in a title.
 */
export function idLabel(id: string): string {
  return id.length > 12 ? `${id.slice(0, 4)}…${id.slice(-4)}` : id
}

/** Accessible label for a row's selection checkbox: type plus short id. */
export function selectLabel(job: Pick<JobItem, 'id' | 'type'>): string {
  return `Select ${job.type || 'job'} ${idLabel(job.id)}`
}

/** Secondary "created" text: a clock time today, a short date and time otherwise. */
export function createdLabel(date: Date | null, now = Date.now()): string {
  if (!date) return '—'
  const ref = new Date(now)
  const sameDay = date.toDateString() === ref.toDateString()
  return sameDay
    ? date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false })
    : date.toLocaleString([], { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', hour12: false })
}

export function truncate(value: string, max = 88): string {
  return value.length <= max ? value : `${value.slice(0, max - 1)}…`
}
