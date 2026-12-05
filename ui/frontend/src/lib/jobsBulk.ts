// What a bulk action will do, in words. Pure. The bar, the confirm dialog and the
// result summary all read from here so they never describe the same action two ways.

export interface BulkItem {
  id: string
  type: string
  queue: string
  /** Display status: dead-lettered wins over the stored failed. */
  status: string
}

/** The server's RetryJob accepts failed and cancelled jobs (a dead-lettered job is a failed job). */
export function isRetryable(item: Pick<BulkItem, 'status'>): boolean {
  return item.status === 'failed' || item.status === 'dead-lettered' || item.status === 'cancelled'
}

export function isDeadLettered(item: Pick<BulkItem, 'status'>): boolean {
  return item.status === 'dead-lettered'
}

function plural(n: number, word: string): string {
  return `${n} ${word}${n === 1 ? '' : 's'}`
}

export interface Scope {
  /** "3 pending jobs" or "5 jobs (3 pending, 2 failed)". */
  noun: string
  byStatus: [string, number][]
  queues: string[]
  sampleTypes: string[]
  /** Selected ids we hold no details for (not on a page we loaded). */
  unknown: number
}

export function describeScope(items: readonly BulkItem[], selectedCount = items.length): Scope {
  const counts = new Map<string, number>()
  const queues = new Set<string>()
  const types = new Set<string>()
  for (const item of items) {
    counts.set(item.status, (counts.get(item.status) ?? 0) + 1)
    if (item.queue) queues.add(item.queue)
    if (item.type) types.add(item.type)
  }
  const byStatus = [...counts].sort((a, b) => b[1] - a[1])
  const unknown = Math.max(0, selectedCount - items.length)
  let noun: string
  if (byStatus.length === 1 && unknown === 0) noun = `${plural(byStatus[0][1], `${byStatus[0][0]} job`)}`
  else if (byStatus.length === 0) noun = plural(selectedCount, 'job')
  else noun = `${plural(selectedCount, 'job')} (${byStatus.map(([s, n]) => `${n} ${s}`).join(', ')}${unknown ? `, ${unknown} not shown` : ''})`
  return { noun, byStatus, queues: [...queues].sort(), sampleTypes: [...types].sort().slice(0, 3), unknown }
}

/** "queues: emails, default · types: SendEmail, ProcessOrder +2 more" */
export function describeWhere(scope: Scope, typeCount: number): string {
  const parts: string[] = []
  if (scope.queues.length > 0) parts.push(`${scope.queues.length === 1 ? 'queue' : 'queues'}: ${scope.queues.slice(0, 3).join(', ')}${scope.queues.length > 3 ? ` +${scope.queues.length - 3}` : ''}`)
  if (scope.sampleTypes.length > 0) parts.push(`${scope.sampleTypes.length === 1 && typeCount === 1 ? 'type' : 'types'}: ${scope.sampleTypes.join(', ')}${typeCount > scope.sampleTypes.length ? ` +${typeCount - scope.sampleTypes.length} more` : ''}`)
  return parts.join(' · ')
}

export function typeCountOf(items: readonly BulkItem[]): number {
  return new Set(items.map((i) => i.type).filter(Boolean)).size
}

/**
 * Server skip reasons in plain language. `status` is the job's display status when
 * known: the real server answers a wrong-status retry with a bare "internal error",
 * which says nothing; the status turns it into the actual reason.
 */
export function skipReasonText(reason: string, action: 'retry' | 'delete', status = ''): string {
  const r = reason.trim()
  if (r === 'not found') return 'The job no longer exists.'
  if (r === 'running') return 'The job is running.'
  if (r.startsWith('workflow parent')) return 'A workflow parent: delete the workflow instead.'
  if (r.startsWith('fan-out sub-job of a non-terminal parent')) return 'Part of a workflow that is still running; delete it once the workflow finishes.'
  if (r.startsWith('fan-out sub-job')) return 'Part of a workflow: retry the parent job instead.'
  if (r === 'unsupported by storage') return 'This server does not support that action.'
  if (r === 'invalid id') return 'The job id is not valid.'
  const cannot = /^cannot retry: status is (\S+)/.exec(r)
  if (cannot) return `${cannot[1]} jobs cannot be retried (only failed or cancelled jobs can).`
  if (r === 'internal error' && action === 'retry' && status && !isRetryable({ status })) {
    return `${status} jobs cannot be retried (only failed or cancelled jobs can).`
  }
  return `The server could not process this job (${r || 'no reason given'}).`
}

/** Why Retry is unavailable for this selection, or '' when it applies to at least one job. */
export function retryDisabledReason(items: readonly BulkItem[], selectedCount: number): string {
  if (selectedCount === 0) return ''
  if (items.length < selectedCount) return ''
  if (items.some(isRetryable)) return ''
  const statuses = [...new Set(items.map((i) => i.status))].join(', ')
  return `Only failed or cancelled jobs can be retried; the selection is ${statuses}.`
}

/** The most common job types among the given (failed) rows: "SendEmail ×5". Ties keep first-seen order. */
export function groupFailures(items: readonly { type: string }[], top = 3): { type: string; count: number }[] {
  const counts = new Map<string, number>()
  for (const item of items) if (item.type) counts.set(item.type, (counts.get(item.type) ?? 0) + 1)
  return [...counts].map(([type, count]) => ({ type, count })).sort((a, b) => b.count - a.count).slice(0, top)
}

/**
 * Statuses where a worker may be mid-run or the job is parked on purpose. Deleting one is
 * not the same act as deleting a finished job, and the server will do it without asking
 * (DeleteJob has no status guard), so the bulk delete excludes them unless the reader opts in.
 */
export function isActiveStatus(status: string): boolean {
  return status === 'running' || status === 'waiting' || status === 'retrying' || status === 'paused'
}

/** "2 running, 1 paused" for the excluded set, largest first. */
export function describeActive(items: readonly BulkItem[]): string {
  const counts = new Map<string, number>()
  for (const item of items) counts.set(item.status, (counts.get(item.status) ?? 0) + 1)
  return [...counts].sort((a, b) => b[1] - a[1]).map(([s, n]) => `${n} ${s}`).join(', ')
}
