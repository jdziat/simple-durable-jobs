import { describe, expect, test } from 'vitest'
import {
  ariaSortFor,
  defaultDir,
  filterQueues,
  LIST_PAGE,
  MAX_RETRY_ALL,
  mixLabel,
  mixSegments,
  nextSort,
  pagesFor,
  parseQueuesQuery,
  pausedBacklogGrowing,
  planRetry,
  purgeScope,
  queueBacklog,
  queueRateLevel,
  openWorkParts,
  RETRY_CONFIRM_WORD,
  retryConfirmCopy,
  retryFailureMessage,
  queueAgeLevel,
  queueFailureRate,
  queueJobsHref,
  queuesHash,
  rateFraction,
  rateText,
  retryAllAvailability,
  retryScope,
  SORT_OPTIONS,
  sortQueues,
  sortSelect,
  toQueueRow,
  totalsOf,
  type QueueRow,
} from './queuesModel'
import { deriveStatusStrip } from './statusStrip'
import { AGE_DANGER_AFTER_SEC, AGE_WARN_AFTER_SEC } from './ageHeat'

const NOW = 1_800_000_000_000

function row(over: Partial<QueueRow> = {}): QueueRow {
  return { name: 'default', pending: 0, running: 0, completed: 0, failed: 0, paused: 0, retrying: 0, waiting: 0, cancelled: 0, total: 0, isPaused: false, oldestPendingAt: null, ...over }
}

describe('toQueueRow', () => {
  test('reads int64 strings and bigints, sums the total, converts the timestamp', () => {
    const r = toQueueRow({
      name: 'q', pending: 1n, running: '2', completed: 3, failed: 4, paused: 5, retrying: 6, waiting: 7, cancelled: 8,
      isPaused: true, oldestPendingAt: { toDate: () => new Date(NOW) },
    })
    expect(r).toMatchObject({ pending: 1, running: 2, completed: 3, failed: 4, paused: 5, retrying: 6, waiting: 7, cancelled: 8, total: 36, isPaused: true, oldestPendingAt: NOW })
  })

  test('missing fields are zero and an absent or invalid timestamp is null', () => {
    expect(toQueueRow({ name: 'q' })).toMatchObject({ total: 0, isPaused: false, oldestPendingAt: null })
    expect(toQueueRow({ name: 'q', oldestPendingAt: { toDate: () => new Date('nope') } }).oldestPendingAt).toBeNull()
    expect(toQueueRow({ name: 'q', pending: 'x' }).pending).toBe(0)
  })
})

describe('failure rate: the strip definition', () => {
  test('failed over completed + failed + cancelled', () => {
    const r = row({ failed: 5, completed: 10, cancelled: 5 })
    expect(queueFailureRate(r)).toBe(25)
    expect(rateText(r)).toBe('25.0%')
  })

  test('pending and running jobs are not finished, so they do not dilute the rate', () => {
    expect(queueFailureRate(row({ failed: 1, completed: 1, pending: 1000, running: 1000 }))).toBe(50)
  })

  test('the fraction shows the denominator: failed / finished, empty when nothing finished', () => {
    expect(rateFraction(row({ failed: 7, completed: 6, cancelled: 2 }))).toBe('7 / 15')
    expect(rateFraction(row({ failed: 1500, completed: 500 }))).toBe('1,500 / 2,000')
    expect(rateFraction(row({ pending: 4 }))).toBe('')
  })

  test('nothing finished is a dash, not 0%', () => {
    expect(queueFailureRate(row({ pending: 4 }))).toBeNull()
    expect(rateText(row({ pending: 4 }))).toBe('—')
  })

  test('agrees with the shell status strip for a one-queue fleet', () => {
    const r = row({ failed: 7, completed: 93 })
    const strip = deriveStatusStrip(
      { totalPending: 0, totalRunning: 0, totalCompleted: 93, totalFailed: 7, totalPaused: 0, totalRetrying: 0, totalWaiting: 0, totalCancelled: 0, activeWorkers: 1, oldestPendingAt: null, queues: [] },
      NOW,
      { error: false, lastUpdated: NOW },
    )
    expect(strip.chips.find((c) => c.id === 'failure-rate')?.label).toBe(`${rateText(r)} lifetime fail rate`)
  })
})

describe('queueAgeLevel: shared pending thresholds', () => {
  test.each([
    [AGE_WARN_AFTER_SEC - 1, 'neutral'],
    [AGE_WARN_AFTER_SEC, 'warn'],
    [AGE_DANGER_AFTER_SEC - 1, 'warn'],
    [AGE_DANGER_AFTER_SEC, 'danger'],
  ] as const)('%is old is %s', (sec, level) => {
    expect(queueAgeLevel(row({ oldestPendingAt: NOW - sec * 1000 }), NOW)).toBe(level)
  })

  test('a paused queue heats like any other (its own row must show an old backlog behind a pause); nothing pending is neutral', () => {
    expect(queueAgeLevel(row({ isPaused: true, oldestPendingAt: NOW - 3_600_000 }), NOW)).toBe('danger')
    expect(queueAgeLevel(row({ isPaused: true, oldestPendingAt: NOW - 150_000 }), NOW)).toBe('warn')
    expect(queueAgeLevel(row(), NOW)).toBe('neutral')
  })

  test('paused with pending jobs is "backlog growing"; paused and empty, or active, is not', () => {
    const z = { pending: 0, running: 0, retrying: 0, waiting: 0 }
    expect(pausedBacklogGrowing({ ...z, isPaused: true, pending: 2 })).toBe(true)
    expect(pausedBacklogGrowing({ ...z, isPaused: true, retrying: 1 })).toBe(true)
    expect(pausedBacklogGrowing({ ...z, isPaused: true })).toBe(false)
    // Running jobs are already claimed, and paused JOBS are parked on purpose: neither piles up.
    expect(pausedBacklogGrowing({ ...z, isPaused: true, running: 4 })).toBe(false)
    // ...nor do paused jobs: the row has some, the QUEUE is paused, and still nothing is piling up.
    expect(pausedBacklogGrowing({ ...z, isPaused: true, paused: 3 } as Parameters<typeof pausedBacklogGrowing>[0])).toBe(false)
    expect(pausedBacklogGrowing({ ...z, isPaused: false, pending: 9 })).toBe(false)
  })
})

describe('Mix bar', () => {
  const r = row({ completed: 40, failed: 3, pending: 12, running: 2, retrying: 1, cancelled: 0, paused: 0, waiting: 0 })

  test('only non-empty statuses, attention first then in flight then done', () => {
    expect(mixSegments(r).map((s) => s.id)).toEqual(['failed', 'retrying', 'running', 'pending', 'completed'])
  })

  test('the label names every segment with its count', () => {
    expect(mixLabel(r)).toBe('3 failed, 1 retrying, 2 running, 12 pending, 40 completed')
    expect(mixLabel(row())).toBe('No jobs')
    expect(mixLabel(row({ completed: 1500 }))).toBe('1,500 completed')
  })

  test('an empty queue has no segments', () => {
    expect(mixSegments(row())).toEqual([])
  })
})

describe('sort', () => {
  const rows = [
    row({ name: 'b', failed: 2, completed: 8, pending: 1, oldestPendingAt: NOW - 30_000 }),
    row({ name: 'a', failed: 0, completed: 10, pending: 9 }),
    row({ name: 'c', failed: 5, completed: 5, pending: 4, oldestPendingAt: NOW - 700_000 }),
    row({ name: 'd', failed: 0, pending: 2, isPaused: true, oldestPendingAt: NOW - 900_000 }),
  ]
  const names = (key: Parameters<typeof sortQueues>[1], dir: 'asc' | 'desc') => sortQueues(rows, key, dir, NOW).map((r) => r.name)

  test('name, both ways', () => {
    expect(names('name', 'asc')).toEqual(['a', 'b', 'c', 'd'])
    expect(names('name', 'desc')).toEqual(['d', 'c', 'b', 'a'])
  })

  test('open work is pending + running + retrying + waiting: paused jobs are shown separately, finished and failed are not in it', () => {
    const r = row({ pending: 1, running: 2, retrying: 3, waiting: 4, paused: 5, completed: 100, failed: 50, cancelled: 9 })
    expect(queueBacklog(r)).toBe(10)
    expect(openWorkParts(r)).toBe('1 pending + 2 running + 3 retrying + 4 waiting')
    expect(sortQueues([row({ name: 'x', pending: 1 }), row({ name: 'y', running: 3 }), row({ name: 'z', failed: 99 })], 'backlog', 'desc', NOW).map((q) => q.name)).toEqual(['y', 'x', 'z'])
  })

  test('counts: largest first descending, smallest first ascending, ties by name', () => {
    expect(names('pending', 'desc')).toEqual(['a', 'c', 'd', 'b'])
    expect(names('failed', 'desc')).toEqual(['c', 'b', 'a', 'd'])
    expect(names('failed', 'asc')).toEqual(['a', 'd', 'b', 'c'])
  })

  test('failure rate: highest first; a queue with nothing finished sorts as zero', () => {
    expect(names('rate', 'desc')).toEqual(['c', 'b', 'a', 'd'])
  })

  test('oldest pending: oldest first descending; a queue with nothing pending is last', () => {
    expect(names('oldest', 'desc')).toEqual(['d', 'c', 'b', 'a'])
  })

  test('needs attention: failing first, then the hottest age, then paused, then name', () => {
    expect(names('attention', 'desc')).toEqual(['c', 'b', 'd', 'a'])
  })

  test('attention puts a hot clean queue above a cool clean one; an old paused queue is as hot as any (paused wins the tie)', () => {
    const list = [row({ name: 'cool', oldestPendingAt: NOW - 10_000 }), row({ name: 'hot', oldestPendingAt: NOW - 700_000 }), row({ name: 'old-but-paused', isPaused: true, oldestPendingAt: NOW - 9_000_000 })]
    expect(sortQueues(list, 'attention', 'desc', NOW).map((r) => r.name)).toEqual(['old-but-paused', 'hot', 'cool'])
  })

  test('does not mutate its input', () => {
    const copy = rows.map((r) => r.name)
    sortQueues(rows, 'name', 'desc', NOW)
    expect(rows.map((r) => r.name)).toEqual(copy)
  })
})

describe('the phone sort Select represents any applied sort', () => {
  test('every key in its natural direction is a choice, and the default selects "Needs attention first"', () => {
    const s = sortSelect({ sort: 'attention', dir: 'desc' })
    expect(s.value).toBe('attention:desc')
    expect(s.options.map((o) => o.value)).toEqual(['attention:desc', 'name:asc', 'backlog:desc', 'pending:desc', 'running:desc', 'paused:desc', 'failed:desc', 'rate:desc', 'oldest:desc', 'total:desc'])
  })

  test('a header-reversed column (failed ascending) is added as its own option and selected', () => {
    const s = sortSelect({ sort: 'failed', dir: 'asc' })
    expect(s.value).toBe('failed:asc')
    expect(s.options.at(-1)).toEqual({ value: 'failed:asc', label: 'Most failed, ascending' })
    expect(sortSelect({ sort: 'name', dir: 'desc' }).options.at(-1)?.label).toBe('Name, descending')
  })

  test('whatever the URL can carry is representable', () => {
    for (const o of SORT_OPTIONS) for (const dir of ['asc', 'desc'] as const) {
      const s = sortSelect({ sort: o.value, dir })
      expect(s.options.map((x) => x.value)).toContain(s.value)
    }
  })
})

describe('header sort state', () => {
  test('only the active column reports a direction', () => {
    expect(ariaSortFor('failed', { sort: 'failed', dir: 'desc' })).toBe('descending')
    expect(ariaSortFor('failed', { sort: 'failed', dir: 'asc' })).toBe('ascending')
    expect(ariaSortFor('pending', { sort: 'failed', dir: 'desc' })).toBe('none')
  })

  test('the default attention order marks no column', () => {
    expect(ariaSortFor('attention', { sort: 'attention', dir: 'desc' })).toBe('none')
    expect(ariaSortFor('name', { sort: 'attention', dir: 'desc' })).toBe('none')
  })

  test('clicking flips the active column and opens a new one in its natural direction', () => {
    expect(nextSort({ sort: 'failed', dir: 'desc' }, 'failed')).toEqual({ sort: 'failed', dir: 'asc' })
    expect(nextSort({ sort: 'failed', dir: 'desc' }, 'name')).toEqual({ sort: 'name', dir: 'asc' })
    expect(nextSort({ sort: 'name', dir: 'asc' }, 'pending')).toEqual({ sort: 'pending', dir: 'desc' })
    expect(defaultDir('name')).toBe('asc')
    expect(defaultDir('rate')).toBe('desc')
  })
})

describe('URL', () => {
  test('default view writes a bare hash', () => {
    expect(queuesHash({ q: '', sort: 'attention', dir: 'desc' })).toBe('#/queues')
  })

  test('round-trips filter and sort', () => {
    const view = { q: 'mail', sort: 'failed' as const, dir: 'asc' as const }
    expect(queuesHash(view)).toBe('#/queues?q=mail&sort=failed%3Aasc')
    expect(parseQueuesQuery(queuesHash(view))).toEqual(view)
  })

  test('garbage never throws and falls back to the default', () => {
    expect(parseQueuesQuery('#/queues?sort=nope:up&q=')).toEqual({ q: '', sort: 'attention', dir: 'desc' })
    expect(parseQueuesQuery('#/queues')).toEqual({ q: '', sort: 'attention', dir: 'desc' })
    expect(parseQueuesQuery(undefined as unknown as string)).toEqual({ q: '', sort: 'attention', dir: 'desc' })
  })

  test('a sort with no direction opens in its natural one', () => {
    expect(parseQueuesQuery('#/queues?sort=name')).toMatchObject({ sort: 'name', dir: 'asc' })
    expect(parseQueuesQuery('#/queues?sort=pending')).toMatchObject({ sort: 'pending', dir: 'desc' })
  })

  test('filter is a case-insensitive substring and trims', () => {
    const rows = [row({ name: 'Emails' }), row({ name: 'default' })]
    expect(filterQueues(rows, ' mail ').map((r) => r.name)).toEqual(['Emails'])
    expect(filterQueues(rows, '').length).toBe(2)
  })
})

describe('totals and links', () => {
  test('sum every status across all rows', () => {
    const t = totalsOf([row({ pending: 1, failed: 2, total: 3 }), row({ pending: 4, completed: 5, total: 9 })])
    expect(t).toMatchObject({ pending: 5, failed: 2, completed: 5, total: 12 })
  })

  test('queue links use the Jobs serializer: status before queue, encoded', () => {
    expect(queueJobsHref('emails')).toBe('#/jobs?queue=emails')
    expect(queueJobsHref('emails', 'failed')).toBe('#/jobs?status=failed&queue=emails')
    expect(queueJobsHref('a b&c')).toBe('#/jobs?queue=a+b%26c')
  })
})

describe('retry all failed', () => {
  test('offered for 1..1000 failed jobs, with a reason otherwise', () => {
    expect(retryAllAvailability(1)).toEqual({ ok: true, reason: '' })
    expect(retryAllAvailability(MAX_RETRY_ALL).ok).toBe(true)
    expect(retryAllAvailability(0).ok).toBe(false)
    const over = retryAllAvailability(MAX_RETRY_ALL + 1)
    expect(over.ok).toBe(false)
    expect(over.reason).toContain('1,000')
  })

  test('reads only as many pages as the bulk cap allows', () => {
    expect(pagesFor(0)).toBe(1)
    expect(pagesFor(LIST_PAGE)).toBe(1)
    expect(pagesFor(LIST_PAGE + 1)).toBe(2)
    expect(pagesFor(5000)).toBe(MAX_RETRY_ALL / LIST_PAGE)
  })

  test('the plan dedupes ids across pages and counts dead-lettered jobs apart', () => {
    const plan = planRetry([
      { id: 'a', deadLetteredAt: null },
      { id: 'b', deadLetteredAt: new Date() },
      { id: 'a', deadLetteredAt: null },
      { id: 'c', deadLetteredAt: undefined },
    ])
    expect(plan).toEqual({ ids: ['a', 'b', 'c'], failed: 2, deadLettered: 1 })
  })

  test('the plan never carries more than one bulk call can take', () => {
    const jobs = Array.from({ length: MAX_RETRY_ALL + 5 }, (_, i) => ({ id: `j${i}`, deadLetteredAt: null }))
    expect(planRetry(jobs).ids).toHaveLength(MAX_RETRY_ALL)
  })

  test('the scope names the queue, the count and the dead-lettered share', () => {
    expect(retryScope('emails', { ids: ['a'], deadLettered: 0 })).toBe('1 failed job in "emails"')
    expect(retryScope('emails', { ids: ['a', 'b', 'c'], deadLettered: 2 })).toBe('3 failed jobs in "emails" (2 dead-lettered)')
  })
})

describe('confirm copy', () => {
  test('a queue-wide retry is confirmed by typing REQUEUE, like every other retry', () => {
    expect(RETRY_CONFIRM_WORD).toBe('REQUEUE')
    const copy = retryConfirmCopy('emails', { ids: ['a', 'b'], deadLettered: 1 })
    expect(copy.confirmWord).toBe('REQUEUE')
    expect(copy.confirmLabel).toBe('Retry 2')
    expect(copy.title).toBe('Retry failed jobs in "emails"')
    expect(copy.scope).toContain('2 failed jobs in "emails" (1 dead-lettered)')
    expect(copy.scope).toContain('jobs that fail after this are not included')
    expect(copy.body).toContain('saved checkpoints are cleared')
  })

  test('the purge says it includes dead-lettered jobs and that the count is an upper bound as of the last refresh', () => {
    expect(purgeScope('failed', 7)).toBe('Up to 7 failed jobs, dead-lettered ones included. The count is as of the last refresh and can change before the purge runs.')
    expect(purgeScope('completed', 1)).toBe('Up to 1 completed job. The count is as of the last refresh and can change before the purge runs.')
    expect(purgeScope('completed', 1500)).toContain('Up to 1,500 completed jobs')
  })

  test('a retry that did not finish says some jobs may have been retried, and the timeout in seconds', () => {
    expect(retryFailureMessage('emails', 40, '[canceled] The operation was aborted due to timeout', 30)).toBe('Retry on "emails" took longer than 30s. Some of the 40 jobs may have been retried; the list was refreshed.')
    expect(retryFailureMessage('emails', 40, 'db is down', 30)).toBe('Retry on "emails" failed: db is down. Some of the 40 jobs may have been retried; the list was refreshed.')
    expect(retryFailureMessage('emails', 1, '', 30)).toBe('Retry on "emails" failed. The job may have been retried; the list was refreshed.')
  })
})

describe('queueRateLevel: the Queues column wears the same severity as the chip and the card', () => {
  const r = (failed: number, completed: number, cancelled = 0) => queueRateLevel({ failed, completed, cancelled })
  test('boundaries 0.99 / 1 / 4.99 / 5 percent', () => {
    expect(r(99, 9901)).toBe('neutral')
    expect(r(1, 99)).toBe('warn')
    expect(r(499, 9501)).toBe('warn')
    expect(r(5, 95)).toBe('danger')
    expect(r(0, 0)).toBe('neutral')
  })
  test('cancelled jobs are in the denominator (the one formula)', () => {
    // 1 / (98 + 1 + 1) = 1.0% amber; without the cancelled one in the denominator it would be 1/99 = 1.01%: same band, so probe the edge:
    expect(r(5, 90, 5)).toBe('danger') // 5 / 100
    expect(r(5, 95, 0)).toBe('danger') // 5 / 100
    expect(r(5, 95, 1)).toBe('warn') // 5 / 101 = 4.95%
  })
})
