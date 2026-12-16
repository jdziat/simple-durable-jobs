// Workflow progress as honest segments. Pure.
//
// The server reports counts per workflow, not per status, so a racing or buggy
// roll-up can report completed + failed > total. A bar drawn from those would
// overflow, so each segment is clamped against what is left of the track, in
// the order that matters most to an operator: done, failed, running, then waiting.
// The text keeps the unclamped running figure, so a bar never hides a number.
//
// What the server can and cannot say (ui/service.go, ListWorkflows): it derives the
// roll-up from fan-out counters: running = total - completed - failed - cancelled, so
// "running" here means "in progress" (running AND pending children together) and
// cancelled children are in neither segment: they fall out as the remainder. The words
// below say "in progress" and "other" rather than claiming a split the data does not have.

export interface WorkflowCounts {
  total: number
  completed: number
  failed: number
  running: number
}

export interface Segments {
  total: number
  completed: number
  failed: number
  /** In progress (the server's "running" counts pending children too), clamped to what the track has room for. */
  runningBar: number
  /** Running as reported. */
  running: number
  /** The remainder: neither done, failed nor in progress. The server's roll-up leaves cancelled children here. */
  other: number
  /** The counts did not fit the total and were clamped. */
  clamped: boolean
}

export function segmentsOf(counts: WorkflowCounts): Segments {
  const total = Math.max(0, counts.total)
  let budget = total
  const completed = Math.min(Math.max(0, counts.completed), budget)
  budget -= completed
  const failed = Math.min(Math.max(0, counts.failed), budget)
  budget -= failed
  const runningBar = Math.min(Math.max(0, counts.running), budget)
  budget -= runningBar
  const clamped = counts.completed > completed || counts.failed > failed || counts.running > runningBar
  return { total, completed, failed, runningBar, running: Math.max(0, counts.running), other: Math.max(0, budget), clamped }
}

/** Share of the track for one segment, 0..100. */
export function segmentPct(count: number, total: number): number {
  if (total <= 0) return 0
  return Math.max(0, Math.min(100, (count / total) * 100))
}

/** Completed share, 0..100, never past aria-valuemax. */
export function progressPct(s: Pick<Segments, 'completed' | 'total'>): number {
  if (s.total === 0) return 0
  return Math.min(100, Math.round((s.completed / s.total) * 100))
}

/** "3/10 completed, 1 failed, 2 in progress, 4 other": every segment as words. */
export function progressWords(s: Segments): string {
  const parts = [`${s.completed}/${s.total} completed`]
  if (s.failed > 0) parts.push(`${s.failed} failed`)
  if (s.running > 0) parts.push(`${s.running} in progress`)
  if (s.other > 0) parts.push(`${s.other} other`)
  return parts.join(', ')
}

/**
 * The root job's own outcome, which the child counters cannot show: a root can fail after every child
 * completed (its own handler errored), and a bar that is 100% green would then claim success. Empty when
 * the root did not fail.
 */
export function rootFailedNote(rootStatus: string, s: Pick<Segments, 'completed' | 'total' | 'failed'>): string {
  if (rootStatus !== 'failed') return ''
  if (s.total > 0 && s.completed === s.total && s.failed === 0) return 'Root failed after children completed'
  return 'Root job failed'
}

/** progressWords plus the root's failure, so the bar's accessible name never says "completed" for a failed workflow. */
export function progressWordsWithRoot(s: Segments, rootStatus: string): string {
  const note = rootFailedNote(rootStatus, s)
  return note ? `${progressWords(s)}, ${note.toLowerCase()}` : progressWords(s)
}
