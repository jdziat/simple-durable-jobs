import { describe, expect, test } from 'vitest'
import {
  backlogOf,
  deriveVerdict,
  oldestPendingQueue,
  recentFailures,
  statusGroups,
  statusHref,
  throughputPerMinute,
  toFailureRow,
  queueBacklog,
  topQueues,
  type VerdictCell,
} from './dashboardModel'
import { formatFailureRate } from './statusStrip'
import { queueBacklog as queueBacklogOfRow, rateText, type QueueRow } from './queuesModel'
import { deriveStatusStrip, NO_WORKER_GRACE_MS, type StatusHealth } from './statusStrip'
import { AGE_DANGER_AFTER_SEC, AGE_WARN_AFTER_SEC } from './ageHeat'
import type { QueueStat, StatsSnapshot } from './stores/stats.svelte'

const NOW = 1_800_000_000_000
const FRESH: StatusHealth = { error: false, lastUpdated: NOW - 1000 }

function snap(over: Partial<StatsSnapshot> = {}): StatsSnapshot {
  return {
    totalPending: 0, totalRunning: 0, totalCompleted: 0, totalFailed: 0, totalPaused: 0,
    totalRetrying: 0, totalWaiting: 0, totalCancelled: 0, activeWorkers: 2, oldestPendingAt: null, queues: [], ...over,
  }
}

function queue(over: Partial<QueueStat> = {}): QueueStat {
  return { name: 'default', pending: 0, running: 0, completed: 0, failed: 0, paused: 0, retrying: 0, waiting: 0, cancelled: 0, isPaused: false, oldestPendingAt: null, total: 0, ...over }
}

const cell = (cells: VerdictCell[], id: VerdictCell['id']) => cells.find((c) => c.id === id)!

describe('deriveVerdict: one source of truth with the shell status strip', () => {
  test('stats not loaded gives no verdict (not zeros)', () => {
    expect(deriveVerdict(null, NOW, { error: false, lastUpdated: 0 })).toEqual({ state: 'unavailable', headline: '', staleForMs: 0, cells: [] })
  })

  test('calm: All clear, five cells, every tone neutral', () => {
    const v = deriveVerdict(snap({ totalCompleted: 10 }), NOW, FRESH)
    expect(v.state).toBe('calm')
    expect(v.headline).toBe('All clear')
    expect(v.cells.map((c) => c.id)).toEqual(['failed', 'oldest-pending', 'failure-rate', 'workers', 'backlog'])
    expect(v.cells.map((c) => c.tone)).toEqual(['neutral', 'neutral', 'neutral', 'neutral', 'neutral'])
  })

  test('a failure makes the failed and failure-rate cells danger, like the chips', () => {
    const stats = snap({ totalFailed: 7, totalCompleted: 93 })
    const v = deriveVerdict(stats, NOW, FRESH)
    expect(v.state).toBe('attention')
    expect(v.headline).toBe('Needs attention')
    expect(cell(v.cells, 'failed')).toMatchObject({ value: '7', tone: 'danger', quiet: false, href: '#/jobs?status=failed' })
    expect(cell(v.cells, 'failure-rate')).toMatchObject({ value: '7.00%', tone: 'danger', quiet: false })
    const chips = deriveStatusStrip(stats, NOW, FRESH).chips.map((c) => c.id)
    expect(chips).toEqual(expect.arrayContaining(['failed', 'failure-rate']))
  })

  test('zero failures: the cells are quiet and not danger', () => {
    const v = deriveVerdict(snap({ totalCompleted: 40 }), NOW, FRESH)
    expect(cell(v.cells, 'failed')).toMatchObject({ value: '0', tone: 'neutral', quiet: true })
    expect(cell(v.cells, 'failure-rate')).toMatchObject({ value: '0.00%', tone: 'neutral', quiet: true })
  })

  test('nothing finished: failure rate is a dash, not 0%', () => {
    const v = deriveVerdict(snap(), NOW, FRESH)
    expect(cell(v.cells, 'failure-rate')).toMatchObject({ value: '—', quiet: true })
  })

  // The status strip and this row must flip at the SAME second: both read ageHeatLevel.
  test.each([
    [AGE_WARN_AFTER_SEC - 1, 'neutral'],
    [AGE_WARN_AFTER_SEC, 'warn'],
    [AGE_DANGER_AFTER_SEC - 1, 'warn'],
    [AGE_DANGER_AFTER_SEC, 'danger'],
  ] as const)('oldest pending at %is is %s, matching the strip chip', (ageSec, tone) => {
    const stats = snap({ oldestPendingAt: NOW - ageSec * 1000 })
    const v = deriveVerdict(stats, NOW, FRESH)
    expect(cell(v.cells, 'oldest-pending').tone).toBe(tone)
    const chip = deriveStatusStrip(stats, NOW, FRESH).chips.find((c) => c.id === 'oldest-pending')
    expect(chip?.tone ?? 'neutral').toBe(tone)
  })

  test('oldest pending shows the same compact age as the chip and opens the queue\'s pending list, never one job', () => {
    const stats = snap({ oldestPendingAt: NOW - (3600 + 59 * 60) * 1000 })
    const v = deriveVerdict(stats, NOW, FRESH, { oldestHref: '#/jobs?status=pending&queue=default' })
    expect(cell(v.cells, 'oldest-pending')).toMatchObject({ value: '1h59m', href: '#/jobs?status=pending&queue=default' })
    expect(cell(v.cells, 'oldest-pending').name).toContain('Show pending jobs')
    expect(cell(deriveVerdict(stats, NOW, FRESH).cells, 'oldest-pending').href).toBe('#/queues')
  })

  test('nothing pending: dash, quiet, says nothing is waiting', () => {
    const c = cell(deriveVerdict(snap(), NOW, FRESH).cells, 'oldest-pending')
    expect(c).toMatchObject({ value: '—', quiet: true, tone: 'neutral' })
    expect(c.title).toBe('Nothing is waiting to be claimed.')
  })

  test('no workers with claimable work is flagged on the workers cell, with the chip tone', () => {
    const stats = snap({ activeWorkers: 0, oldestPendingAt: NOW - NO_WORKER_GRACE_MS - 1000, totalPending: 4 })
    const v = deriveVerdict(stats, NOW, FRESH)
    expect(cell(v.cells, 'workers')).toMatchObject({ value: '0', tone: 'warn', quiet: false })
  })

  test('zero workers with nothing to do is quiet, not an alarm', () => {
    const v = deriveVerdict(snap({ activeWorkers: 0 }), NOW, FRESH)
    expect(cell(v.cells, 'workers')).toMatchObject({ value: '0', tone: 'neutral', quiet: true })
  })

  test('open work adds pending, running, retrying and waiting (never paused, completed or failed jobs)', () => {
    const stats = snap({ totalPending: 1, totalRunning: 2, totalPaused: 3, totalRetrying: 4, totalWaiting: 5, totalCompleted: 100, totalFailed: 50, totalCancelled: 9 })
    expect(backlogOf(stats)).toBe(12)
    const open = cell(deriveVerdict(stats, NOW, FRESH).cells, 'backlog')
    expect(open).toMatchObject({ label: 'Open work', value: '12', tone: 'neutral', quiet: false })
    expect(open.name).toBe('12 open work. Show queues')
    // The tooltip states the exact composition, that running jobs are included, and where paused jobs went.
    expect(open.title).toContain('pending + running + retrying + waiting')
    expect(open.title).not.toContain('+ paused')
    expect(open.title).toContain('Running jobs are included')
    expect(open.title).toContain('Paused jobs are counted separately')
  })

  test('a failed poll makes it stale: last-known figures, never All clear, and every name says stale', () => {
    const v = deriveVerdict(snap({ totalCompleted: 10 }), NOW, { error: true, lastUpdated: NOW - 12_000 })
    expect(v.state).toBe('stale')
    expect(v.headline).toBe('Data is stale')
    expect(v.staleForMs).toBe(12_000)
    expect(v.cells.every((c) => c.name.includes('stale'))).toBe(true)
  })

  test('data older than the stale window is stale even without an error', () => {
    const v = deriveVerdict(snap(), NOW, { error: false, lastUpdated: NOW - 60_000 })
    expect(v.state).toBe('stale')
  })

  test('fresh data is never described as stale', () => {
    expect(deriveVerdict(snap(), NOW, FRESH).cells.some((c) => c.name.includes('stale'))).toBe(false)
  })
})

describe('oldestPendingQueue', () => {
  test('is the active queue that holds the figure the strip reports', () => {
    const stats = snap({
      oldestPendingAt: NOW - 5000,
      queues: [queue({ name: 'a', oldestPendingAt: NOW - 1000 }), queue({ name: 'b', oldestPendingAt: NOW - 5000 })],
    })
    expect(oldestPendingQueue(stats)).toEqual({ queue: 'b', at: NOW - 5000 })
  })

  test('a paused queue is never the answer, even when it holds the oldest job', () => {
    const stats = snap({
      oldestPendingAt: NOW - 1000,
      queues: [queue({ name: 'old-paused', isPaused: true, oldestPendingAt: NOW - 9000 }), queue({ name: 'live', oldestPendingAt: NOW - 1000 })],
    })
    expect(oldestPendingQueue(stats)?.queue).toBe('live')
  })

  test('a paused queue holding the very same timestamp is still skipped, whichever is listed first', () => {
    const stats = snap({
      oldestPendingAt: NOW - 4000,
      queues: [queue({ name: 'paused-first', isPaused: true, oldestPendingAt: NOW - 4000 }), queue({ name: 'live', oldestPendingAt: NOW - 4000 })],
    })
    expect(oldestPendingQueue(stats)?.queue).toBe('live')
  })

  test('nothing pending, or no stats, is null', () => {
    expect(oldestPendingQueue(snap())).toBeNull()
    expect(oldestPendingQueue(null)).toBeNull()
  })
})

describe('statusGroups', () => {
  const groups = statusGroups(snap({ totalFailed: 3, totalRetrying: 0, totalRunning: 2, totalPending: 5, totalWaiting: 0, totalPaused: 1, totalCancelled: 0, totalCompleted: 40 }))

  test('four groups in triage order, every status counted once', () => {
    expect(groups.map((g) => g.id)).toEqual(['attention', 'flight', 'parked', 'done'])
    expect(groups.flatMap((g) => g.cells.map((c) => c.id))).toEqual(['failed', 'retrying', 'running', 'pending', 'waiting', 'paused', 'cancelled', 'completed'])
  })

  test('the cells are worded so a job count is not mistaken for a queue state: "Paused jobs"', () => {
    expect(groups.flatMap((g) => g.cells.map((c) => c.label))).toEqual(['Failed', 'Retrying', 'Running', 'Pending', 'Waiting', 'Paused jobs', 'Cancelled', 'Completed'])
  })

  test('each cell links to the Jobs list for its status through the one serializer', () => {
    for (const g of groups) for (const c of g.cells) expect(c.href).toBe(statusHref(c.id))
    expect(groups[0].cells[0].href).toBe('#/jobs?status=failed')
    expect(groups[1].cells[1].href).toBe('#/jobs?status=pending')
  })

  test('zeros are quiet, counts are not, and only a non-zero failed count carries danger', () => {
    const byId = Object.fromEntries(groups.flatMap((g) => g.cells).map((c) => [c.id, c]))
    expect(byId.retrying).toMatchObject({ count: 0, quiet: true, danger: false })
    expect(byId.running).toMatchObject({ count: 2, quiet: false, danger: false })
    expect(byId.failed).toMatchObject({ count: 3, quiet: false, danger: true })
    expect(statusGroups(snap())[0].cells[0]).toMatchObject({ count: 0, quiet: true, danger: false })
  })

  test('there is no dead-lettered or scheduled cell: the API has no such counter', () => {
    const ids = groups.flatMap((g) => g.cells.map((c) => c.id as string))
    expect(ids).not.toContain('dead-lettered')
    expect(ids).not.toContain('scheduled')
  })
})

describe('recent failures', () => {
  const at = (ms: number) => ({ toDate: () => new Date(ms) })
  const job = (id: string, over: Record<string, unknown> = {}) => ({ id, type: 'SendEmail', queue: 'default', status: 'failed', lastError: 'boom\nstack line', createdAt: at(1000), ...over })

  test('reason is the first line of the error; empty when none was recorded', () => {
    expect(toFailureRow(job('a')).reason).toBe('boom')
    expect(toFailureRow(job('b', { lastError: '' })).reason).toBe('')
  })

  test('a dead-letter reason stands in when there is no last error', () => {
    expect(toFailureRow(job('a', { lastError: '', deadLetterReason: 'max retries exhausted' })).reason).toBe('max retries exhausted')
  })

  test('failure time prefers dead-lettered, then finished, then created', () => {
    expect(toFailureRow(job('a', { deadLetteredAt: at(9000), completedAt: at(5000) })).at?.getTime()).toBe(9000)
    expect(toFailureRow(job('a', { completedAt: at(5000) })).at?.getTime()).toBe(5000)
    expect(toFailureRow(job('a')).at?.getTime()).toBe(1000)
    expect(toFailureRow(job('a', { createdAt: undefined })).at).toBeNull()
    expect(toFailureRow(job('a', { deadLetteredAt: at(9000) })).deadLettered).toBe(true)
    expect(toFailureRow(job('a')).deadLettered).toBe(false)
  })

  test('keeps the server\'s order (completed_at desc) and cuts to five: an old job that just failed stays first', () => {
    // j0 was created long ago (1000) but is the newest failure; the server put it first.
    const jobs = Array.from({ length: 8 }, (_, i) => job(`j${i}`, { createdAt: at(i === 0 ? 1 : 9000 - i), completedAt: at(9000 - i) }))
    expect(recentFailures(jobs).map((r) => r.id)).toEqual(['j0', 'j1', 'j2', 'j3', 'j4'])
  })

  test('the link encodes the id', () => {
    expect(toFailureRow(job('a b/c')).href).toBe('#/jobs/a%20b%2Fc')
  })
})

describe('one definition of backlog, on every page', () => {
  const qs = [
    queue({ name: 'default', pending: 4, running: 4, paused: 1, failed: 7, completed: 8 }),
    queue({ name: 'emails', pending: 2, running: 1, retrying: 1, waiting: 0, completed: 3 }),
  ]

  test('a queue\'s backlog on the Dashboard is the Queues row\'s backlog', () => {
    const fromDashboard = new Map(topQueues(qs).map((q) => [q.name, queueBacklog(q)]))
    for (const q of qs) expect(fromDashboard.get(q.name)).toBe(queueBacklogOfRow(q as QueueRow))
    // The paused job is NOT in it: 4 pending + 4 running = 8, which is what the row's own columns add to.
    expect(fromDashboard.get('default')).toBe(8)
    expect(fromDashboard.get('emails')).toBe(4)
  })

  test('Open work reconciles on sight: the header, every queue row and the census cells all add up', () => {
    const stats = snap({ queues: qs, totalPending: 6, totalRunning: 5, totalPaused: 1, totalRetrying: 1, totalWaiting: 0 })
    const census = Object.fromEntries(statusGroups(stats).flatMap((g) => g.cells).map((c) => [c.id, c.count]))
    const open = Number(cell(deriveVerdict(stats, NOW, FRESH).cells, 'backlog').value)
    // header = census cells (pending + running + retrying + waiting), paused jobs shown on their own
    expect(open).toBe(census.pending + census.running + census.retrying + census.waiting)
    expect(open + census.paused).not.toBe(open)
    // = sum of the queue rows, and each row is its own columns' sum
    expect(open).toBe(qs.reduce((n, q) => n + queueBacklogOfRow(q as QueueRow), 0))
    for (const q of qs) expect(queueBacklogOfRow(q as QueueRow)).toBe(q.pending + q.running + q.retrying + q.waiting)
  })

  test('the header Backlog is the sum of every queue\'s', () => {
    const stats = snap({ queues: qs, totalPending: 6, totalRunning: 5, totalPaused: 1, totalRetrying: 1, totalWaiting: 0 })
    expect(backlogOf(stats)).toBe(qs.reduce((n, q) => n + queueBacklog(q), 0))
  })

  test('the failure rate is one function: per queue and fleet-wide agree when there is one queue', () => {
    const q = queue({ name: 'solo', failed: 7, completed: 11, cancelled: 1 })
    const fleet = deriveVerdict(snap({ totalFailed: 7, totalCompleted: 11, totalCancelled: 1, queues: [q] }), NOW, FRESH)
    expect(cell(fleet.cells, 'failure-rate').value).toBe(rateText(q))
  })
})

describe('throughput and top queues', () => {
  test('finished jobs per minute over the period', () => {
    expect(throughputPerMinute({ completed: [30, 30], failed: [0, 0] }, '1h')).toBe(1)
    expect(throughputPerMinute({ completed: [1440], failed: [1440] }, '24h')).toBe(2)
    expect(throughputPerMinute({ completed: [10080], failed: [] }, '7d')).toBe(1)
    expect(throughputPerMinute({ completed: [43200], failed: [] }, '30d')).toBe(1)
    expect(throughputPerMinute({ completed: [5], failed: [5] }, 'bogus')).toBe(0)
  })

  test('top queues: backlog, then failures, then name; cut to n', () => {
    const qs = [
      queue({ name: 'c', pending: 1 }),
      queue({ name: 'b', pending: 5 }),
      queue({ name: 'a', pending: 5, failed: 2 }),
      queue({ name: 'd', pending: 5, failed: 2 }),
      queue({ name: 'e' }),
    ]
    expect(topQueues(qs, 4).map((q) => q.name)).toEqual(['a', 'd', 'b', 'c'])
  })

  test('at most five queues, whatever the fleet size: the sparkline requests are capped with them', () => {
    const many = Array.from({ length: 20 }, (_, i) => queue({ name: `q${String(i).padStart(2, '0')}`, pending: i }))
    expect(topQueues(many)).toHaveLength(5)
    expect(topQueues(many).map((q) => q.name)).toEqual(['q19', 'q18', 'q17', 'q16', 'q15'])
  })

  test('failed and completed do not count as backlog', () => {
    expect(topQueues([queue({ name: 'x', failed: 9, completed: 9 }), queue({ name: 'y', pending: 1 })]).map((q) => q.name)).toEqual(['y', 'x'])
    // paused jobs are parked, not open work: a queue with only those ranks with the empty ones (by name)
    expect(topQueues([queue({ name: 'x', failed: 9, completed: 9 }), queue({ name: 'y', paused: 1 })]).map((q) => q.name)).toEqual(['x', 'y'])
  })
})

describe('Dashboard failure-rate card follows the shared severity', () => {
  const rateCell = (failed: number, completed: number) => cell(deriveVerdict(snap({ totalFailed: failed, totalCompleted: completed }), NOW, FRESH).cells, 'failure-rate')

  test('under 1% the card is neutral text (the figure is still there), 1% amber, 5% red', () => {
    expect(rateCell(1, 1999)).toMatchObject({ value: '0.05%', tone: 'neutral' })
    expect(rateCell(99, 9901).tone).toBe('neutral')
    expect(rateCell(1, 99).tone).toBe('warn')
    expect(rateCell(499, 9501).tone).toBe('warn')
    expect(rateCell(5, 95).tone).toBe('danger')
    // the seed's 36.8% stays red
    expect(rateCell(7, 12).tone).toBe('danger')
  })

  test('a neutral rate still states the exact formula in its tooltip', () => {
    expect(rateCell(1, 1999).title).toContain('completed + failed + cancelled')
  })

  test('the Dashboard\'s fleet rate equals the sum over its queues (one formula, one denominator)', () => {
    const qs = [queue({ name: 'a', failed: 7, completed: 7, cancelled: 1 }), queue({ name: 'b', failed: 2, completed: 40, cancelled: 3 })]
    const totals = { totalFailed: 9, totalCompleted: 47, totalCancelled: 4, queues: qs }
    const v = cell(deriveVerdict(snap(totals), NOW, FRESH).cells, 'failure-rate')
    const denominators = qs.reduce((n, q) => n + q.failed + q.completed + q.cancelled, 0)
    expect(v.value).toBe(formatFailureRate((9 / denominators) * 100))
  })
})
