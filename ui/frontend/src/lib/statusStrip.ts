// Pure derivation for the shell status strip. Kept out of the component so the
// thresholds, the "unavailable is not zero" rule and the "stale is not current"
// rule are unit-testable.

import { ageHeatLevel } from './ageHeat'
import type { StatsSnapshot } from './stores/stats.svelte'

/** How often the stats store polls GetStats. */
export const POLL_INTERVAL_MS = 5000
/**
 * How long after a change-driven refresh the one settle refresh runs. The server
 * serves queue-depth stats (GetStats, ListQueues) from a coalescing cache whose
 * TTL is `defaultHotStatsCacheTTL`, pkg/storage/hot_stats_cache.go:26 (2s). A read
 * inside that window can still show the pre-change state, so this MUST stay above
 * the TTL; settle.test.ts parses the Go constant and fails if it does not.
 */
export const HOT_STATS_SETTLE_MS = 2200
/** Data older than this many polls, or any failed poll, is shown as stale. */
export const STALE_AFTER_POLLS = 3
export const STALE_AFTER_MS = STALE_AFTER_POLLS * POLL_INTERVAL_MS

export type ChipId = 'no-workers' | 'failed' | 'failure-rate' | 'oldest-pending'

export interface StatusChip {
  id: ChipId
  tone: 'danger' | 'warn'
  /** Visible text on wide screens. */
  label: string
  /** Visible text when the strip is narrow: shorter, but still words, never a bare number. */
  short: string
  /** Full accessible name; the visible parts are aria-hidden. */
  name: string
  /** Hover text explaining what the number measures. */
  title: string
  href: string
}

export interface StatusHealth {
  /** The most recent GetStats poll failed. */
  error: boolean
  /** Epoch ms of the last successful poll; 0 when none has succeeded. */
  lastUpdated: number
}

export type StatusStrip =
  /** Stats never loaded: render nothing. */
  | { state: 'unavailable'; chips: [] }
  /** Fresh data, nothing wrong. */
  | { state: 'calm'; chips: [] }
  /** Fresh data, something needs a look. */
  | { state: 'attention'; chips: StatusChip[] }
  /** Last-known data, shown de-emphasised with the age of the last good poll. */
  | { state: 'stale'; chips: StatusChip[]; staleForMs: number }

/** 7 -> "7", 1234 -> "1,234". */
function count(n: number): string {
  return n.toLocaleString('en-US')
}

export function formatFailureRate(percent: number): string {
  return `${percent.toFixed(percent >= 10 ? 1 : 2)}%`
}

/** Compact age used in the chip: 1h59m, 5m3s, 42s, 3d. */
export function formatAge(ms: number): string {
  const total = Math.max(0, Math.floor(ms / 1000))
  const days = Math.floor(total / 86400)
  if (days > 0) return `${days}d`
  const hours = Math.floor(total / 3600)
  const minutes = Math.floor((total % 3600) / 60)
  if (hours > 0) return `${hours}h${minutes}m`
  if (minutes > 0) return `${minutes}m${total % 60}s`
  return `${total}s`
}

/**
 * Failed share of everything that finished (completed + failed + cancelled), 0..100, or null when
 * nothing has finished. The one definition of "failure rate": the status chip, the Dashboard verdict
 * and each Queues row all call it, so one fact never reads two ways.
 */
export function failureRatePct(failed: number, completed: number, cancelled: number): number | null {
  const finished = completed + failed + cancelled
  return finished > 0 ? (failed / finished) * 100 : null
}

// How bad a lifetime failure RATE is. A rate is a proportion, not a count: 0.05% (a handful of failures in a
// large history) is not an incident, so it must not wear the colour of one. One set of thresholds, read by the
// shell chip, the Dashboard verdict card and the Queues column, so the same rate never has two severities.
// (The "N failed" chip stays red whenever failed > 0: that one is a count of jobs someone should look at.)

/** A lifetime failure rate at or above this (percent) is amber. Below it the rate is neutral text. */
export const FAIL_RATE_WARN_PCT = 1
/** A lifetime failure rate at or above this (percent) is red. */
export const FAIL_RATE_DANGER_PCT = 5

export type FailRateLevel = 'neutral' | 'warn' | 'danger'

/** Severity of a failure rate in percent (compared as-is, never rounded first); null (nothing finished) is neutral. */
export function failRateLevel(pct: number | null): FailRateLevel {
  if (pct === null) return 'neutral'
  if (pct >= FAIL_RATE_DANGER_PCT) return 'danger'
  if (pct >= FAIL_RATE_WARN_PCT) return 'warn'
  return 'neutral'
}

/**
 * What every failure rate on every page means, said once. Shown as the tooltip beside each figure so
 * the same number never needs a second explanation, and a per-queue rate is never mistaken for the
 * fleet's (they share the formula, not the denominator).
 */
export const FAILURE_RATE_NOTE = 'Lifetime failed / total finished jobs (completed + failed + cancelled), not a recent window. Under 1% is neutral, 1% to under 5% amber, 5% and over red.'

/** The same sentence with this figure's numbers in it. */
export function failureRateTitle(failed: number, finished: number): string {
  return `Lifetime failed / total: ${failed.toLocaleString('en-US')} of ${finished.toLocaleString('en-US')} finished jobs (completed + failed + cancelled)`
}

/** The one compact chip the header shows while data is stale: "Stale 8s". */
export function staleChipText(staleForMs: number): string {
  return staleForMs > 0 ? `Stale ${formatAge(staleForMs)}` : 'Stale'
}

/** Claimable work must be this old before 'No workers' fires. */
export const NO_WORKER_GRACE_MS = 30_000

export function isStale(health: StatusHealth, now: number): boolean {
  return health.error || (health.lastUpdated > 0 && now - health.lastUpdated > STALE_AFTER_MS)
}

/**
 * Chips for the last stats snapshot. Severity of the oldest-pending chip comes
 * from ageHeatLevel, the same function the Dashboard tile and the Queues and
 * Jobs age cells use, so one fact never has two colours.
 */
function deriveChips(stats: StatsSnapshot, now: number, stale: boolean): StatusChip[] {
  const chips: StatusChip[] = []
  const note = stale ? ', stale' : ''

  const age = stats.oldestPendingAt !== null ? Math.max(0, now - stats.oldestPendingAt) : null
  const ageLevel = age !== null ? ageHeatLevel(Math.floor(age / 1000)) : 'neutral'

  // Work is claimable right now (oldestPendingAt is dequeue-eligible and
  // excludes paused queues and future-scheduled jobs) or running, and
  // nobody is there to do it. activeWorkers counts workers HOLDING a job, so
  // a bare pending count would false-alarm on healthy idle workers.
  // Grace: a job enqueued a moment ago has not been polled yet even with idle workers.
  const claimable = stats.oldestPendingAt !== null && now - stats.oldestPendingAt >= NO_WORKER_GRACE_MS
  if (stats.activeWorkers === 0 && (claimable || stats.totalRunning > 0)) {
    const detail =
      stats.totalRunning > 0
        ? `${count(stats.totalRunning)} running with no active worker`
        : `claimable work waiting (${count(stats.totalPending)} pending total)`
    chips.push({
      id: 'no-workers',
      tone: stats.totalRunning > 0 || ageLevel === 'danger' ? 'danger' : 'warn',
      label: 'No workers',
      short: 'No workers',
      name: `No active workers, ${detail}${note}. Show queues`,
      title: `No active workers: ${detail}. Nothing will be processed until a worker starts.`,
      href: '#/queues',
    })
  }

  if (stats.totalFailed > 0) {
    const noun = stats.totalFailed === 1 ? 'job' : 'jobs'
    chips.push({
      id: 'failed',
      tone: 'danger',
      label: `${count(stats.totalFailed)} failed`,
      short: `${count(stats.totalFailed)} failed`,
      name: `${count(stats.totalFailed)} failed ${noun}${note}. Show failed jobs`,
      title: `${count(stats.totalFailed)} failed ${noun} across all queues, lifetime`,
      href: '#/jobs?status=failed',
    })

    const terminal = stats.totalCompleted + stats.totalFailed + stats.totalCancelled
    const pct = failureRatePct(stats.totalFailed, stats.totalCompleted, stats.totalCancelled)
    // Hidden below the amber threshold: a 0.05% rate is not something to put in the header (the Dashboard card keeps it, as neutral text).
    const level = failRateLevel(pct)
    if (pct !== null && level !== 'neutral') {
      const rate = formatFailureRate(pct)
      chips.push({
        id: 'failure-rate',
        tone: level,
        label: `${rate} lifetime fail rate`,
        short: `${rate} lifetime`,
        name: `${rate} failure rate, lifetime failed over total finished${note}. Show failed jobs`,
        title: failureRateTitle(stats.totalFailed, terminal),
        href: '#/jobs?status=failed',
      })
    }
  }

  if (age !== null && ageLevel !== 'neutral') {
    const text = formatAge(age)
    chips.push({
      id: 'oldest-pending',
      tone: ageLevel === 'danger' ? 'danger' : 'warn',
      label: `oldest pending ${text}`,
      short: `oldest ${text}`,
      name: `Oldest pending job is ${text} old${note}. Show queues`,
      title: `Oldest pending job across all queues: ${text}`,
      href: '#/queues',
    })
  }

  return chips
}

/**
 * Never says "All clear" about data it cannot vouch for: no stats renders
 * nothing, and stale stats (failed poll, or older than STALE_AFTER_MS) render
 * the last-known chips de-emphasised next to the age of the last good poll.
 */
export function deriveStatusStrip(stats: StatsSnapshot | null, now: number, health: StatusHealth): StatusStrip {
  if (!stats) return { state: 'unavailable', chips: [] }
  if (isStale(health, now)) {
    return {
      state: 'stale',
      chips: deriveChips(stats, now, true),
      staleForMs: health.lastUpdated > 0 ? Math.max(0, now - health.lastUpdated) : 0,
    }
  }
  const chips = deriveChips(stats, now, false)
  return chips.length > 0 ? { state: 'attention', chips } : { state: 'calm', chips: [] }
}
