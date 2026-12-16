// Waterfall geometry: everything the chart decides before it draws. Pure: no DOM,
// no Svelte, no clock (callers pass `now`), so the layout rules are unit-tested.
//
// Rules this file owns:
//  - Rows are a tree: root, then each fan-out header with its children, then
//    children that belong to no fan-out.
//  - The time domain normally spans the whole workflow. When one open-ended
//    (running) job would stretch the axis far past all finished work, the axis
//    focuses on the finished work instead and the running bar says it goes on.
//  - A job with no start is a point marker (its shape says the status), not a bar. A job
//    with a start and no end is ongoing.
//  - A bar's length never contradicts its printed time without a visible break. On an
//    ordinary axis an ongoing bar is drawn to its true length. On a focused axis (finished
//    work only) an ongoing bar is cut at a cap and carries a break marker, and its real
//    elapsed time is printed beside it.

type TimeLike = { toDate?: () => Date } | null | undefined

export interface JobLike {
  id: string
  status: string
  createdAt?: TimeLike
  startedAt?: TimeLike
  completedAt?: TimeLike
  fanOutId?: string
  fanOutIndex: number
}

export interface FanOutLike {
  id: string
  createdAt?: TimeLike
}

export type Row<J extends JobLike = JobLike, F extends FanOutLike = FanOutLike> =
  | { kind: 'root'; key: string; level: 1; job: J }
  /** `status` is the group's status as the children say it (see fanOutStatus), not the server's stored one. */
  | { kind: 'fanout'; key: string; level: 2; fanOut: F; status: string }
  | { kind: 'job'; key: string; level: 2 | 3; job: J }

export const ROW_HEIGHT = 48
export const BAR_HEIGHT = 24
export const AXIS_HEIGHT = 36
export const MIN_TIMELINE_WIDTH = 640
export const TIMELINE_LEFT_INSET = 6
/** Room right of the plot for the chevron that says a running job goes on. */
export const RIGHT_GUTTER = 24
export const MIN_BAR_WIDTH = 14
export const ONGOING_BAR_MIN_WIDTH = 72
export const ONGOING_BAR_MAX_WIDTH = 160
export const OUTLIER_RATIO = 8
export const OUTLIER_MIN_DELTA_MS = 60_000
export const LABEL_WIDTH_MIN = 420
export const LABEL_WIDTH_MAX = 520
export const LABEL_WIDTH_VW = 32
export const MOBILE_LABEL_WIDTH_MIN = 300
export const MOBILE_LABEL_WIDTH_MAX = 360
export const MOBILE_LABEL_WIDTH_VW = 42
/** At or below this container width the chart is a stacked list, not a gantt. */
export const COMPACT_MAX_WIDTH = 720
/** Half the width of a point marker (a job that has not started), for keeping it inside the plot. */
export const MARKER_HALF = 7
/** Plain words for the scale, shown next to the chart whenever the axis is focused. */
/** The phone's one line: the Key and the tooltip carry the rest. */
export const SCALE_NOTE_COMPACT = 'Scale: finished jobs only'
export const SCALE_NOTE = 'Scale: finished jobs only. A slanted break marks a running job cut short; its real time is printed beside it.'

export function ms(value: TimeLike): number | null {
  if (!value?.toDate) return null
  const t = value.toDate().getTime()
  return Number.isNaN(t) ? null : t
}

export function clamp(value: number, min: number, max: number): number {
  return Math.min(max, Math.max(min, value))
}

// ---- rows ------------------------------------------------------------------

/**
 * A fan-out group's status, read from its children. The stored status lags (it said "pending" beside a
 * running child and a completed one): any failed child makes the group failed, else any running or retrying
 * child makes it running, else it is completed once every child is, else pending (nothing has started). A
 * stored terminal status wins (a group the server closed is not re-opened by a poll), and a group with no
 * children in the tree keeps its stored status.
 */
export function fanOutStatus(stored: string, children: readonly { status: string }[]): string {
  if (stored === 'completed' || stored === 'failed' || stored === 'cancelled') return stored
  if (children.length === 0) return stored
  if (children.some((c) => c.status === 'failed')) return 'failed'
  if (children.some((c) => c.status === 'running' || c.status === 'retrying')) return 'running'
  if (children.every((c) => c.status === 'completed')) return 'completed'
  return 'pending'
}

export function buildRows<J extends JobLike, F extends FanOutLike & { status?: string }>(root: J, fanOuts: readonly F[], children: readonly J[]): Row<J, F>[] {
  const sorted = [...fanOuts].sort((a, b) => (ms(a.createdAt) ?? 0) - (ms(b.createdAt) ?? 0))
  const byFanOut = new Map<string, J[]>()
  for (const job of children) {
    if (!job.fanOutId) continue
    const bucket = byFanOut.get(job.fanOutId) ?? []
    bucket.push(job)
    byFanOut.set(job.fanOutId, bucket)
  }
  const rows: Row<J, F>[] = [{ kind: 'root', key: `root:${root.id}`, level: 1, job: root }]
  for (const fanOut of sorted) {
    const jobs = [...(byFanOut.get(fanOut.id) ?? [])].sort((a, b) => a.fanOutIndex - b.fanOutIndex)
    rows.push({ kind: 'fanout', key: `fanout:${fanOut.id}`, level: 2, fanOut, status: fanOutStatus(fanOut.status ?? 'pending', jobs) })
    for (const job of jobs) rows.push({ kind: 'job', key: `job:${job.id}`, level: 3, job })
  }
  for (const job of children) {
    if (!job.fanOutId) rows.push({ kind: 'job', key: `job:${job.id}`, level: 2, job })
  }
  return rows
}

/**
 * Keeps the root, the job rows that match, and the fan-out header of any group that
 * still has a matching job. An empty match leaves the root alone.
 */
export function filterRows<J extends JobLike, F extends FanOutLike>(rows: readonly Row<J, F>[], keep: (job: J) => boolean): Row<J, F>[] {
  const out: Row<J, F>[] = []
  let pendingHeader: Row<J, F> | null = null
  for (const row of rows) {
    if (row.kind === 'root') out.push(row)
    else if (row.kind === 'fanout') pendingHeader = row
    else if (keep(row.job)) {
      if (row.level === 3 && pendingHeader) {
        out.push(pendingHeader)
        pendingHeader = null
      }
      out.push(row)
    }
    if (row.kind === 'job' && row.level === 2) pendingHeader = null
  }
  return out
}

// ---- time domain and scale -------------------------------------------------

export interface Domain {
  start: number
  end: number
  /** The axis was narrowed to finished work because a running job would dwarf it. */
  focused: boolean
}

export function computeDomain(root: JobLike, children: readonly JobLike[], now: number): Domain {
  let fullMin = ms(root.createdAt) ?? now
  let fullMax = fullMin
  let finiteMin = Number.POSITIVE_INFINITY
  let finiteMax = Number.NEGATIVE_INFINITY
  let hasFiniteWork = false
  let longestOpenEnded = 0

  for (const job of [root, ...children]) {
    const created = ms(job.createdAt)
    const started = ms(job.startedAt)
    const completed = ms(job.completedAt)
    const start = started ?? created
    const end = completed ?? started ?? created

    if (start) fullMin = Math.min(fullMin, start)
    if (created) fullMin = Math.min(fullMin, created)
    fullMax = Math.max(fullMax, completed ?? (started ? now : (created ?? now)), end ?? now)

    if (start && completed && completed >= start) {
      hasFiniteWork = true
      finiteMin = Math.min(finiteMin, start)
      finiteMax = Math.max(finiteMax, completed)
    }
    if (started && !completed) longestOpenEnded = Math.max(longestOpenEnded, now - started)
  }

  const fullRange = Math.max(fullMax - fullMin, 1)
  const finiteRange = hasFiniteWork ? Math.max(finiteMax - finiteMin, 1) : fullRange
  const focus = hasFiniteWork && longestOpenEnded > finiteRange * OUTLIER_RATIO && longestOpenEnded - finiteRange > OUTLIER_MIN_DELTA_MS
  if (focus) {
    const padding = Math.max(1000, finiteRange * 0.12)
    return { start: finiteMin - padding, end: finiteMax + padding, focused: true }
  }
  return { start: fullMin, end: fullMax, focused: false }
}

export interface Scale {
  start: number
  end: number
  range: number
  /** Width of the whole timeline column in px. */
  width: number
  left: number
  inner: number
  plotEnd: number
  /** The axis shows finished work only: ongoing bars are cut with a break. */
  focused: boolean
}

export function makeScale(domain: Domain, width: number): Scale {
  const inner = Math.max(1, width - TIMELINE_LEFT_INSET - RIGHT_GUTTER)
  return {
    start: domain.start,
    end: domain.end,
    range: Math.max(domain.end - domain.start, 1),
    width,
    left: TIMELINE_LEFT_INSET,
    inner,
    plotEnd: TIMELINE_LEFT_INSET + inner,
    focused: domain.focused,
  }
}

export function xForTime(scale: Scale, time: number): number {
  const offset = ((time - scale.start) / scale.range) * scale.inner
  return scale.left + clamp(offset, 0, scale.inner)
}

export interface BarCoords {
  x: number
  width: number
  /** No start yet: drawn as a point, not a bar. */
  pending: boolean
  /** Started and not finished: a bar plus a chevron (and a dashed tail when there is room). */
  ongoing: boolean
  /** Drawn shorter than its real time: the bar carries a break marker and a printed elapsed time. */
  broken: boolean
  naturalEndX: number
}

export function barCoords(job: JobLike, scale: Scale, now: number): BarCoords {
  const created = ms(job.createdAt) ?? now
  const started = ms(job.startedAt)
  const completed = ms(job.completedAt)

  if (!started && !completed) {
    const x = xForTime(scale, created)
    return { x, width: 0, pending: true, ongoing: false, broken: false, naturalEndX: x }
  }

  const start = started ?? created
  const end = completed ?? (started ? now : created)
  const x = xForTime(scale, start)
  const naturalEndX = xForTime(scale, end)
  const naturalWidth = Math.max(MIN_BAR_WIDTH, naturalEndX - x)

  if (started && !completed) {
    const room = Math.max(MIN_BAR_WIDTH, scale.plotEnd - x)
    if (!scale.focused) {
      // An ordinary axis: the bar is as long as the job has run.
      return { x, width: Math.min(naturalWidth, room), pending: false, ongoing: true, broken: false, naturalEndX }
    }
    const cap = clamp(scale.inner * 0.16, ONGOING_BAR_MIN_WIDTH, ONGOING_BAR_MAX_WIDTH)
    const width = Math.max(MIN_BAR_WIDTH, Math.min(naturalWidth, cap, room))
    return { x, width, pending: false, ongoing: true, broken: naturalWidth > width + 1, naturalEndX }
  }
  return { x, width: naturalWidth, pending: false, ongoing: false, broken: false, naturalEndX }
}

/** Where each fan-out's dashed connector starts: just left of its earliest child bar. */
export function connectorStarts<J extends JobLike, F extends FanOutLike>(rows: readonly Row<J, F>[], scale: Scale, now: number): Map<string, number> {
  const starts = new Map<string, number[]>()
  for (const row of rows) {
    if (row.kind !== 'job' || !row.job.fanOutId) continue
    const list = starts.get(row.job.fanOutId) ?? []
    list.push(barCoords(row.job, scale, now).x)
    starts.set(row.job.fanOutId, list)
  }
  const out = new Map<string, number>()
  for (const [id, xs] of starts) {
    const finite = xs.filter(Number.isFinite)
    if (finite.length > 0) out.set(id, Math.max(TIMELINE_LEFT_INSET, Math.min(...finite) - 8))
  }
  return out
}

// ---- markers and ongoing decoration ---------------------------------------

export type MarkerShape = 'diamond' | 'triangle' | 'square' | 'bars' | 'ring'

/** The same shape the row's status glyph uses, so a point on the track and its row agree. */
export function markerShape(status: string): MarkerShape {
  switch (status) {
    case 'failed': return 'triangle'
    case 'cancelled': return 'square'
    case 'paused': return 'bars'
    case 'waiting': return 'ring'
    default: return 'diamond'
  }
}

/**
 * Where a point marker (a job with no start time) sits. NOT at a time position: it has none. It is pinned to
 * the left of the track, in a "no start time" gutter, so no marker ever implies "this happened at the end".
 */
export function pendingMarkerX(scale: Scale): number {
  return scale.left + MARKER_HALF + NO_START_PAD
}

/** Gap between the track edge and the marker, and between the marker and its label. */
export const NO_START_PAD = 4
export const NO_START_LABEL = 'no start time'
/** The label's drawn width in the 12px mono face (13 characters), used to keep the fan-out spine off it. */
export const NO_START_LABEL_PX = 98

/**
 * Where the "no start time" label starts, or null when it cannot be drawn without colliding. The fan-out
 * connector spine is a vertical dashed line at a time position; where that position falls inside the label's
 * box (it did at 1440px) the line cut through the words. The label then moves to just right of the spine, or
 * is dropped (the marker, its tooltip and the row's accessible name still say "not started") when it would
 * run past the plot.
 */
export function noStartLabelX(scale: Scale, spineX: number | undefined): number | null {
  const base = pendingMarkerX(scale) + MARKER_HALF + 8
  if (spineX === undefined) return base
  const pad = 3
  if (spineX + pad < base || spineX - pad > base + NO_START_LABEL_PX) return base
  const shifted = spineX + 8
  return shifted + NO_START_LABEL_PX <= scale.plotEnd ? shifted : null
}

export interface OngoingLayout {
  /** Where the bar ends (and the break marker sits, when broken). */
  breakX: number
  labelX: number
  /** The elapsed-time label is only printed beside a broken bar, and only when it fits. */
  labelFits: boolean
  chevronX: number
  tailStart: number
  tailEnd: number
  /** The dashed tail is only drawn when it is long enough to read as a line. */
  hasTail: boolean
}

const GLYPH_PX = 7

export function ongoingLayout(c: BarCoords, scale: Scale, labelChars: number): OngoingLayout {
  const breakX = c.x + c.width
  const labelX = breakX + 10
  const labelEnd = c.broken ? labelX + labelChars * GLYPH_PX : breakX
  const chevronX = Math.min(labelEnd + 4, scale.plotEnd + 4)
  const tailStart = chevronX + 12
  return {
    breakX,
    labelX,
    labelFits: c.broken && labelEnd <= scale.plotEnd,
    chevronX,
    tailStart,
    tailEnd: scale.plotEnd,
    hasTail: scale.plotEnd - tailStart > 8,
  }
}

// ---- axis ------------------------------------------------------------------

const TICK_STEPS_MS = [
  1000, 2000, 5000, 10_000, 15_000, 30_000,
  60_000, 2 * 60_000, 5 * 60_000, 10_000 * 60, 15 * 60_000, 30 * 60_000,
  3_600_000, 3 * 3_600_000, 6 * 3_600_000, 12 * 3_600_000, 86_400_000,
]
/** Labels need room: no closer than this many px. */
export const MIN_TICK_GAP = 88

export interface Tick {
  time: number
  x: number
  label: string
}

function pad(n: number): string {
  return String(n).padStart(2, '0')
}

export function tickLabel(time: number, step: number): string {
  const d = new Date(time)
  const clock = step < 60_000 ? `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}` : `${pad(d.getHours())}:${pad(d.getMinutes())}`
  return step >= 86_400_000 ? `${d.getMonth() + 1}/${d.getDate()} ${clock}` : clock
}

/** The smallest step that keeps ticks at least MIN_TICK_GAP apart, so a long span cannot produce hundreds. */
export function tickStep(range: number, innerWidth: number): number {
  const maxTicks = Math.max(2, Math.floor(innerWidth / MIN_TICK_GAP))
  return TICK_STEPS_MS.find((step) => range / step <= maxTicks) ?? TICK_STEPS_MS[TICK_STEPS_MS.length - 1]
}

export function ticks(scale: Scale): Tick[] {
  const step = tickStep(scale.range, scale.inner)
  const out: Tick[] = []
  for (let t = Math.ceil(scale.start / step) * step; t <= scale.end && out.length < 200; t += step) {
    out.push({ time: t, x: xForTime(scale, t), label: tickLabel(t, step) })
  }
  return out
}

// ---- durations and summary -------------------------------------------------

export function formatDuration(value: number): string {
  if (!Number.isFinite(value) || value < 0) return '-'
  if (value < 1000) return `${Math.round(value)}ms`
  if (value < 60_000) return `${(value / 1000).toFixed(1)}s`
  if (value < 3_600_000) return `${Math.floor(value / 60_000)}m ${Math.floor((value % 60_000) / 1000)}s`
  return `${Math.floor(value / 3_600_000)}h ${Math.floor((value % 3_600_000) / 60_000)}m`
}

/** Run time: start to end (or to now while running). Null before the job started. */
export function jobDurationMs(job: JobLike, now: number): number | null {
  const started = ms(job.startedAt)
  if (started === null) return null
  const ended = ms(job.completedAt) ?? now
  return Math.max(0, ended - started)
}

const STATUS_ORDER = ['completed', 'running', 'pending', 'retrying', 'waiting', 'paused', 'failed', 'cancelled']

export interface WfSummary {
  jobs: number
  children: number
  fanOuts: number
  byStatus: [string, number][]
  count: (status: string) => number
  /** Root creation to root completion (or now); null without a created time. */
  totalMs: number | null
}

export function summarize(root: JobLike, children: readonly JobLike[], fanOutCount: number, now: number): WfSummary {
  const counts = new Map<string, number>()
  for (const job of [root, ...children]) counts.set(job.status, (counts.get(job.status) ?? 0) + 1)
  const known = STATUS_ORDER.filter((s) => counts.has(s))
  const rest = [...counts.keys()].filter((s) => !STATUS_ORDER.includes(s)).sort()
  const start = ms(root.createdAt)
  return {
    jobs: children.length + 1,
    children: children.length,
    fanOuts: fanOutCount,
    byStatus: [...known, ...rest].map((s) => [s, counts.get(s) ?? 0] as [string, number]),
    count: (status) => counts.get(status) ?? 0,
    totalMs: start === null ? null : Math.max(0, (ms(root.completedAt) ?? now) - start),
  }
}

/** "1 root, 3 children, 2 completed, 1 failed, total 15s": the chart as a sentence. */
export function summaryText(s: WfSummary): string {
  const parts = ['1 root', `${s.children} ${s.children === 1 ? 'child' : 'children'}`]
  for (const [status, n] of s.byStatus) parts.push(`${n} ${status}`)
  if (s.totalMs !== null) parts.push(`total ${formatDuration(s.totalMs)}`)
  return parts.join(', ')
}

// ---- layout ----------------------------------------------------------------

export function responsiveLabelWidth(containerWidth: number): number {
  if (containerWidth <= 0) return LABEL_WIDTH_MIN
  if (containerWidth <= COMPACT_MAX_WIDTH) {
    return clamp(containerWidth * (MOBILE_LABEL_WIDTH_VW / 100), MOBILE_LABEL_WIDTH_MIN, MOBILE_LABEL_WIDTH_MAX)
  }
  return clamp(containerWidth * (LABEL_WIDTH_VW / 100), LABEL_WIDTH_MIN, LABEL_WIDTH_MAX)
}

export interface Layout {
  compact: boolean
  labelWidth: number
  timelineWidth: number
}

export function layoutFor(containerWidth: number): Layout {
  const compact = containerWidth > 0 && containerWidth <= COMPACT_MAX_WIDTH
  const labelWidth = responsiveLabelWidth(containerWidth)
  return { compact, labelWidth, timelineWidth: Math.max(MIN_TIMELINE_WIDTH, Math.floor(containerWidth - labelWidth)) }
}

/** Percent offsets for the stacked list's duration bar (same scale as the gantt, drawn in %). */
export function barPercent(job: JobLike, scale: Scale, now: number): { left: number; width: number; pending: boolean; ongoing: boolean; broken: boolean } {
  const c = barCoords(job, scale, now)
  const left = ((c.x - scale.left) / scale.inner) * 100
  const width = c.pending ? 0 : (c.width / scale.inner) * 100
  return { left: clamp(left, 0, 100), width: clamp(width, 0, 100 - clamp(left, 0, 100)), pending: c.pending, ongoing: c.ongoing, broken: c.broken }
}
