// The job page's point of view on time: created, waited, ran, ended. Pure: no DOM, no
// clock (callers pass ONE `now`), so every status's reading is unit-tested and every
// figure on the card (the wait, the run, "10m10s ago") comes from the same instant.

import { absolute, duration } from '../../lib/time'

/** Same style as the page's durations: 5s, 1m35s, 2h1m. */
const fmt = (ms: number): string => duration(0, ms)

export interface LifecycleInput {
  status: string
  createdAt: Date | null
  startedAt: Date | null
  completedAt: Date | null
  deadLetteredAt: Date | null
}

/** A moment, spelled both ways from the same `now`. */
export interface Moment {
  /** "10m10s ago" */
  ago: string
  /** "22:40:15 PST" */
  at: string
}

export interface LifecycleEnd {
  /** "Completed", "Failed", "Running", ...: the word for the last node. */
  label: string
  /** Status for the node's shape (a dead-lettered job is failed). */
  status: string
  /** When it ended; null while it has not, and when the server did not record it. */
  at: Moment | null
  /** The job is still in motion: there is no end yet. */
  open: boolean
  /** The whole cell for an open job ("Running for 5m38s", "Pending"); '' once it has ended. */
  caption: string
}

export interface Lifecycle {
  end: LifecycleEnd
  created: Moment | null
  started: Moment | null
  /** created -> started, or -> now while it still waits; null when it is not known. */
  waitMs: number | null
  waitText: string
  waitOpen: boolean
  /** started -> ended, or -> now while it runs; null before it starts or when the end was not recorded. */
  runMs: number | null
  runText: string
  runOpen: boolean
  /** A finished job with no recorded end: its run time is unknown, not "still growing". */
  runUnknown: boolean
  /** Proportional shares of the bar, 0..1 (a missing segment has 0); never clamped. */
  waitShare: number
  runShare: number
  /** The segment is under MIN_SHARE of the bar: it is drawn at a minimum width, so the bar says so. */
  waitTiny: boolean
  runTiny: boolean
  /** The whole thing as a sentence, for assistive tech. */
  text: string
}

/** Below this share a segment is drawn at its minimum width and flagged "not to scale". */
export const MIN_SHARE = 0.02

const END_LABELS: Record<string, string> = {
  completed: 'Completed',
  failed: 'Failed',
  cancelled: 'Cancelled',
  running: 'Running',
  pending: 'Pending',
  paused: 'Paused',
  waiting: 'Waiting',
  retrying: 'Retrying',
}

const FINISHED = new Set(['completed', 'failed', 'cancelled'])

function span(from: Date | null, to: number): number | null {
  if (!from) return null
  return Math.max(0, to - from.getTime())
}

function moment(date: Date | null, now: number): Moment | null {
  if (!date) return null
  return { ago: `${duration(date, now)} ago`, at: absolute(date) }
}

export function lifecycleOf(job: LifecycleInput, now: number): Lifecycle {
  const status = job.deadLetteredAt ? 'failed' : job.status
  const finished = FINISHED.has(status)
  const endDate = finished ? job.completedAt ?? job.deadLetteredAt : null
  const label = END_LABELS[status] ?? (status ? status[0].toUpperCase() + status.slice(1) : 'Unknown')
  const started = job.startedAt

  // A finished job with no recorded end has no run time: do not let "now" stretch it forever.
  const runUnknown = finished && !!started && !endDate
  const waitOpen = !started && !finished
  let waitMs: number | null
  if (started) waitMs = span(job.createdAt, started.getTime())
  else if (finished) waitMs = endDate ? span(job.createdAt, endDate.getTime()) : null
  else waitMs = span(job.createdAt, now)
  const runOpen = !!started && !finished
  const runMs = !started || runUnknown ? null : span(started, endDate ? endDate.getTime() : now)

  let waitShare = 0
  let runShare = 0
  if (waitMs !== null && runMs !== null) {
    const total = waitMs + runMs
    waitShare = total === 0 ? 0.5 : waitMs / total
    runShare = total === 0 ? 0.5 : runMs / total
  } else if (waitMs !== null) {
    waitShare = 1
  } else if (runMs !== null) {
    runShare = 1
  }
  const both = waitMs !== null && runMs !== null
  const waitTiny = both && waitShare < MIN_SHARE
  const runTiny = both && runShare < MIN_SHARE

  const open = !finished
  const caption = !open ? '' : job.status === 'running' && runMs !== null ? `Running for ${fmt(runMs)}` : label

  const parts: string[] = []
  if (waitMs !== null) parts.push(waitOpen ? `waiting ${fmt(waitMs)} so far` : `waited ${fmt(waitMs)}`)
  if (runUnknown) parts.push('ran for an unknown time')
  else if (runMs !== null) parts.push(runOpen ? `running ${fmt(runMs)} so far` : `ran ${fmt(runMs)}`)
  if (finished) parts.push(`then ${label.toLowerCase()}`)
  else if (waitMs === null && runMs === null) parts.push(label.toLowerCase())
  const text = `${parts[0][0].toUpperCase()}${parts.join(', ').slice(1)}.`

  return {
    end: { label, status, at: moment(endDate, now), open, caption },
    created: moment(job.createdAt, now),
    started: moment(started, now),
    waitMs,
    waitText: waitMs === null ? '—' : fmt(waitMs),
    waitOpen,
    runMs,
    runText: runMs === null ? '—' : fmt(runMs),
    runOpen,
    runUnknown,
    waitShare,
    runShare,
    waitTiny,
    runTiny,
    text,
  }
}
