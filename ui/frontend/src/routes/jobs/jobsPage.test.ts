import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'

// The controller's bulk-safety rules. The client is faked so a test decides when each
// request answers, which is what makes "the filter changed while it was in flight" testable.

const fake = vi.hoisted(() => ({
  listJobs: vi.fn(),
  bulkRetryJobs: vi.fn(),
  bulkDeleteJobs: vi.fn(),
  retryJob: vi.fn(),
  pauseJob: vi.fn(),
  resumeJob: vi.fn(),
  cancelJob: vi.fn(),
  deleteJob: vi.fn(),
  watchEvents: vi.fn(),
  getStats: vi.fn(),
}))
vi.mock('../../lib/client', () => ({ jobsClient: fake }))
// The triage default reads the status strip's numbers; the test sets them directly.
const statsBox = vi.hoisted(() => ({ value: null as null | { totalFailed: number; totalRunning: number } }))
vi.mock('../../lib/stores/stats.svelte', () => ({ stats: statsBox }))

import { createJobsPage } from './jobsPage.svelte'

const ts = () => ({ toDate: () => new Date('2026-12-04T10:00:00Z') })
const job = (id: string, over: Record<string, unknown> = {}) => ({
  id, type: 'SendEmail', queue: 'default', status: 'failed', attempt: 3, maxRetries: 3,
  createdAt: ts(), startedAt: undefined, completedAt: undefined, deadLetteredAt: undefined, lastError: 'boom', ...over,
})
const ids = (n: number, prefix = 'j') => Array.from({ length: n }, (_, i) => `${prefix}${i}`)

function deferred<T>() {
  let resolve!: (v: T) => void
  const promise = new Promise<T>((r) => { resolve = r })
  return { promise, resolve }
}

let hash = ''
beforeEach(() => {
  hash = ''
  statsBox.value = null
  for (const f of Object.values(fake)) f.mockReset()
  vi.stubGlobal('window', {
    get location() { return { get hash() { return hash }, set hash(v: string) { hash = v } } },
    history: { state: null, replaceState: (_s: unknown, _t: string, url: string) => { hash = url } },
    addEventListener: () => {},
    removeEventListener: () => {},
  })
})
afterEach(() => vi.unstubAllGlobals())

/** A controller whose current page holds `n` jobs out of `total` matching. */
async function loaded(n: number, total: number, over: Record<string, unknown> = {}, startHash = '') {
  hash = startHash
  fake.listJobs.mockImplementation(async () => ({ jobs: ids(n).map((id) => job(id, over)), total: BigInt(total) }))
  const page = createJobsPage(() => {})
  await page.reload()
  page.landData({ jobs: page.jobs, total: page.total })
  return page
}

describe('select all matching (B1)', () => {
  test('a filter change while the walk is in flight leaves the selection empty', async () => {
    const page = await loaded(3, 5)
    page.togglePage()
    const slow = deferred<unknown>()
    fake.listJobs.mockImplementation(async (req: { limit: number }) =>
      req.limit === 100 ? slow.promise : { jobs: [], total: 0n })
    const walk = page.selectAllMatching()
    expect(page.walking).toBe(true)

    page.update({ queue: 'emails' }, 'push')
    slow.resolve({ jobs: ids(5).map((id) => job(id)), total: 5n })
    await walk

    expect(page.selected.size).toBe(0)
    expect(page.allMatching).toBe(false)
    expect(page.walking).toBe(false)
  })

  test('the walk asks every page with the filter and clock it started with', async () => {
    const page = await loaded(3, 5)
    page.togglePage()
    const seen: { queue: string; page: number }[] = []
    fake.listJobs.mockImplementation(async (req: { limit: number; queue: string; page: number }) => {
      if (req.limit !== 100) return { jobs: [], total: 0n }
      seen.push({ queue: req.queue, page: req.page })
      // Mid-walk the reader edits the queue box; the walk must keep asking for the old filter.
      if (req.page === 1) page.update({ queue: 'changed' }, 'typing')
      return { jobs: req.page === 1 ? ids(3).map((id) => job(id)) : ids(2, 'k').map((id) => job(id)), total: 5n }
    })
    await page.selectAllMatching()
    // The filter did change, so the result is discarded; but no request ever mixed the two filters.
    expect(seen.every((s) => s.queue === '')).toBe(true)
    expect(page.selected.size).toBe(0)
  })

  test('Retry and Delete are inert while the walk runs', async () => {
    const page = await loaded(3, 5)
    page.togglePage()
    const slow = deferred<unknown>()
    fake.listJobs.mockImplementation(async (req: { limit: number }) => (req.limit === 100 ? slow.promise : { jobs: [], total: 0n }))
    const walk = page.selectAllMatching()
    page.startBulk('delete')
    expect(page.confirm).toBeNull()
    page.startBulk('retry')
    expect(fake.bulkRetryJobs).not.toHaveBeenCalled()
    slow.resolve({ jobs: ids(5).map((id) => job(id, { status: 'completed' })), total: 5n })
    await walk
    expect(page.selected.size).toBe(5)
  })

  test('a selection of all matching goes stale when the matching total moves, and then refuses to act', async () => {
    const page = await loaded(3, 5, { status: 'completed' })
    page.togglePage()
    fake.listJobs.mockImplementation(async (req: { limit: number }) =>
      req.limit === 100 ? { jobs: ids(5).map((id) => job(id, { status: 'completed' })), total: 5n } : { jobs: [], total: 0n })
    await page.selectAllMatching()
    expect(page.allMatching).toBe(true)
    expect(page.allMatchingStale).toBe(false)

    page.landData({ jobs: page.jobs, total: 6 })
    expect(page.allMatchingStale).toBe(true)
    page.startBulk('delete')
    expect(page.confirm).toBeNull()
  })

  test('a new row on screen that the selection lacks also makes it stale', async () => {
    const page = await loaded(3, 5, { status: 'completed' })
    page.togglePage()
    fake.listJobs.mockImplementation(async (req: { limit: number }) =>
      req.limit === 100 ? { jobs: ids(5).map((id) => job(id, { status: 'completed' })), total: 5n } : { jobs: [], total: 0n })
    await page.selectAllMatching()
    page.landData({ jobs: [...page.jobs.slice(0, 2), { ...page.jobs[0], id: 'brand-new' }], total: 5 })
    expect(page.allMatchingStale).toBe(true)
  })
})

describe('paging (jump to a page)', () => {
  test('jumping writes the URL like Next does, asks for that page, and drops the selection', async () => {
    const page = await loaded(20, 133, {}, '#/jobs?all=1')
    page.togglePage()
    expect(page.selected.size).toBe(20)
    page.goToPage(5)
    expect(hash).toBe('#/jobs?all=1&page=5')
    expect(page.filter.page).toBe(5)
    expect(page.selected.size).toBe(0)
    await vi.waitFor(() => expect(fake.listJobs).toHaveBeenLastCalledWith(expect.objectContaining({ page: 5 }), expect.anything()))
  })

  test('a jump past the end lands on the last page; one to the page already shown does nothing', async () => {
    const page = await loaded(20, 133, {}, '#/jobs?all=1')
    page.goToPage(99)
    expect(page.filter.page).toBe(7)
    const reads = fake.listJobs.mock.calls.length
    page.goToPage(7)
    expect(fake.listJobs.mock.calls.length).toBe(reads)
  })

  test('the list shrinking under the reader moves them to the last page that exists, in place, and clears the selection', async () => {
    const page = await loaded(20, 133, {}, '#/jobs?all=1&page=7')
    page.toggleRow('j0')
    expect(page.selected.size).toBe(1)
    // Rows were deleted elsewhere: 45 left, so page 7 is gone. The server answers an empty page 7, then page 3.
    fake.listJobs.mockImplementation(async (req: { page: number }) => ({ jobs: req.page > 3 ? [] : ids(5).map((id) => job(id)), total: 45n }))
    await page.reload()
    expect(page.filter.page).toBe(3)
    expect(hash).toBe('#/jobs?all=1&page=3')
    expect(page.selected.size).toBe(0)
    expect(page.jobs.length).toBe(5)
    expect(fake.listJobs.mock.calls.slice(-2).map((c) => c[0].page)).toEqual([7, 3])
  })

  test('a total of zero lands on page 1', async () => {
    const page = await loaded(20, 133, {}, '#/jobs?all=1&page=7')
    fake.listJobs.mockImplementation(async () => ({ jobs: [], total: 0n }))
    await page.reload()
    expect(page.filter.page).toBe(1)
    expect(hash).toBe('#/jobs?all=1')
  })
})

describe('cross-page retry confirm (B2)', () => {
  test('select all matching under Needs attention always asks before retrying', async () => {
    // The rows on this page are plain failed; the dead-lettered ones are on other pages.
    const page = await loaded(3, 5, { status: 'failed' }, '#/jobs?status=attention')
    page.togglePage()
    fake.listJobs.mockImplementation(async (req: { limit: number }) =>
      req.limit === 100 ? { jobs: ids(5).map((id) => job(id)), total: 5n } : { jobs: [], total: 0n })
    await page.selectAllMatching()
    page.startBulk('retry')
    expect(page.confirm?.kind).toBe('bulk-retry')
    expect(fake.bulkRetryJobs).not.toHaveBeenCalled()
  })

  test('a plain failed page selection (no dead-lettered rows, not cross-page) retries without a dialog', async () => {
    fake.bulkRetryJobs.mockResolvedValue({ count: 3, skipped: [] })
    const page = await loaded(3, 3, { status: 'failed' }, '#/jobs?status=failed')
    page.togglePage()
    page.startBulk('retry')
    expect(page.confirm).toBeNull()
    expect(fake.bulkRetryJobs).toHaveBeenCalledTimes(1)
  })
})

describe('confirm and in-flight bulk calls', () => {
  test('a filter change closes an open confirm', async () => {
    const page = await loaded(3, 3, { status: 'completed' })
    page.togglePage()
    page.startBulk('delete')
    expect(page.confirm?.kind).toBe('bulk-delete')
    page.update({ type: 'Other' }, 'push')
    expect(page.confirm).toBeNull()
  })

  test('a hash change (Back/Forward, a link) closes an open confirm, through applyHash', async () => {
    const page = await loaded(3, 3, { status: 'completed' })
    page.togglePage()
    page.startBulk('delete')
    expect(page.confirm).not.toBeNull()
    hash = '#/jobs?status=paused'
    page.applyHash()
    expect(page.confirm).toBeNull()
  })

  test('skipped ids are never re-selected, and not when the filter changed mid-call', async () => {
    const page = await loaded(3, 3, { status: 'failed' })
    page.togglePage()
    const call = deferred<unknown>()
    fake.bulkRetryJobs.mockImplementation(() => call.promise)
    page.startBulk('retry')
    page.update({ queue: 'elsewhere' }, 'push')
    call.resolve({ count: 1, skipped: [{ id: 'j1', reason: 'internal error' }, { id: 'j2', reason: 'not found' }] })
    await vi.waitFor(() => expect(page.bulkResult).not.toBeNull())
    expect(page.selected.size).toBe(0)
    expect(page.bulkResult?.skipped).toHaveLength(2)
  })

  test('after a result the selection is spent, skipped rows included', async () => {
    const page = await loaded(3, 3, { status: 'failed' })
    page.togglePage()
    fake.bulkRetryJobs.mockResolvedValue({ count: 2, skipped: [{ id: 'j1', reason: 'not found' }] })
    page.startBulk('retry')
    await vi.waitFor(() => expect(page.bulkResult?.count).toBe(2))
    expect(page.selected.size).toBe(0)
  })

  test('the skip reasons reach the result in plain language, with the server text kept', async () => {
    const page = await loaded(2, 2, { status: 'failed' })
    page.togglePage()
    fake.bulkRetryJobs.mockResolvedValue({ count: 0, skipped: [{ id: 'j0', reason: 'internal error' }] })
    page.startBulk('retry')
    await vi.waitFor(() => expect(page.bulkResult).not.toBeNull())
    const skip = page.bulkResult!.skipped[0]
    expect(skip.reason).toBe('The server could not process this job (internal error).')
    expect(skip.raw).toBe('internal error')
  })
})


describe('clear filters and the triage default (C1, C2)', () => {
  test('Clear filters writes all=1, so a reload or a shared link shows what the reader saw (C1)', async () => {
    const page = await loaded(3, 3, {}, '#/jobs?status=failed&queue=emails')
    page.clearFilters()
    expect(hash).toBe('#/jobs?all=1')
    expect(page.filter.all).toBe(true)
    expect(page.filter.status).toBe('')
    expect(page.filter.queue).toBe('')
  })

  test('a bare hash while the page is open (the nav link) re-applies Needs attention and its note (C2)', async () => {
    statsBox.value = { totalFailed: 7, totalRunning: 2 }
    const page = await loaded(3, 3, {}, '#/jobs?status=running')
    expect(page.defaultNote).toBe('')
    hash = '#/jobs'
    page.applyHash()
    expect(page.filter.status).toBe('attention')
    expect(page.defaultNote).toBe('attention')
    expect(hash).toBe('#/jobs?status=attention')
  })

  test('with nothing failed the bare hash becomes all=1, with the matching note (C2)', async () => {
    statsBox.value = { totalFailed: 0, totalRunning: 2 }
    const page = await loaded(3, 3, {}, '#/jobs?status=running')
    hash = '#/jobs'
    page.applyHash()
    expect(page.filter.all).toBe(true)
    expect(page.filter.status).toBe('')
    expect(page.defaultNote).toBe('all')
    expect(hash).toBe('#/jobs?all=1')
  })

  test('a link with a query is a request: no default, and the note is cleared (C2)', async () => {
    statsBox.value = { totalFailed: 7, totalRunning: 2 }
    const page = await loaded(3, 3, {}, '#/jobs?status=running')
    hash = '#/jobs'
    page.applyHash()
    expect(page.defaultNote).toBe('attention')
    hash = '#/jobs?status=paused'
    page.applyHash()
    expect(page.filter.status).toBe('paused')
    expect(page.defaultNote).toBe('')
  })

  test('applyHash resets a stale select-all marker (C2)', async () => {
    statsBox.value = { totalFailed: 7, totalRunning: 2 }
    const page = await loaded(3, 5, { status: 'completed' })
    page.togglePage()
    fake.listJobs.mockImplementation(async (req: { limit: number }) =>
      req.limit === 100 ? { jobs: ids(5).map((id) => job(id, { status: 'completed' })), total: 5n } : { jobs: [], total: 0n })
    await page.selectAllMatching()
    page.landData({ jobs: page.jobs, total: 9 })
    expect(page.allMatchingStale).toBe(true)
    hash = '#/jobs'
    page.applyHash()
    expect(page.allMatchingStale).toBe(false)
    expect(page.allMatching).toBe(false)
  })
})

describe('the walk really uses its snapshot (C3)', () => {
  test('page 2 asks with the filter and clock page 1 used, after a change that does not end the walk', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    try {
      const page = await loaded(3, 5, {}, '#/jobs?since=1h')
      page.togglePage()
      const asked: { sortDir: string; since?: { seconds: bigint }; page: number }[] = []
      fake.listJobs.mockImplementation(async (req: { limit: number; page: number; sortDir: string; since?: { seconds: bigint } }) => {
        if (req.limit !== 100) return { jobs: [], total: 0n }
        asked.push({ sortDir: req.sortDir, since: req.since, page: req.page })
        if (req.page === 1) {
          // Does not change what the list shows (no explicit sort), so the walk is NOT ended; it only
          // changes the live filter object and, an hour on, what "last 1h" would mean now.
          page.update({ dir: 'asc' }, 'push')
          vi.setSystemTime(Date.now() + 3_600_000)
        }
        return { jobs: (req.page === 1 ? ids(3) : ids(2, 'k')).map((id) => job(id)), total: 5n }
      })
      await page.selectAllMatching()
      expect(asked.map((a) => a.page)).toEqual([1, 2])
      expect(asked[1].sortDir).toBe(asked[0].sortDir)
      expect(asked[1].sortDir).toBe('desc')
      expect(asked[1].since?.seconds).toBe(asked[0].since?.seconds)
      expect(page.selected.size).toBe(5)
    } finally {
      vi.useRealTimers()
    }
  })

  test('a second walk cannot start while one is running', async () => {
    const page = await loaded(3, 5)
    page.togglePage()
    const slow = deferred<unknown>()
    let walks = 0
    fake.listJobs.mockImplementation(async (req: { limit: number }) => {
      if (req.limit !== 100) return { jobs: [], total: 0n }
      walks++
      return slow.promise
    })
    const first = page.selectAllMatching()
    const second = page.selectAllMatching()
    slow.resolve({ jobs: ids(5).map((id) => job(id)), total: 5n })
    await Promise.all([first, second])
    expect(walks).toBe(1)
  })
})

describe('a bulk call that outlives the list it was made for (C3)', () => {
  test('the selection is spent even if the reader re-selected after the list changed', async () => {
    const page = await loaded(3, 3, { status: 'failed' })
    page.togglePage()
    const call = deferred<unknown>()
    fake.bulkRetryJobs.mockImplementation(() => call.promise)
    page.startBulk('retry')
    page.update({ queue: 'elsewhere' }, 'push')
    page.toggleRow('j1')
    expect(page.selected.size).toBe(1)
    call.resolve({ count: 3, skipped: [] })
    await vi.waitFor(() => expect(page.bulkResult).not.toBeNull())
    expect(page.selected.size).toBe(0)
  })
})

describe('the confirm while a bulk call runs, and running jobs (one-way door)', () => {
  test('the confirm stays open and inert until the call lands; a second press does nothing', async () => {
    const page = await loaded(3, 3, { status: 'completed' })
    page.togglePage()
    page.startBulk('delete')
    const call = deferred<unknown>()
    fake.bulkDeleteJobs.mockImplementation(() => call.promise)
    page.confirmBulk()
    expect(page.bulkBusy).toBe(true)
    expect(page.confirm).not.toBeNull()
    page.confirmBulk()
    expect(fake.bulkDeleteJobs).toHaveBeenCalledTimes(1)
    call.resolve({ count: 3, skipped: [] })
    await vi.waitFor(() => expect(page.confirm).toBeNull())
    expect(page.bulkBusy).toBe(false)
  })

  async function mixed() {
    fake.listJobs.mockImplementation(async () => ({
      jobs: [job('p1', { status: 'pending' }), job('p2', { status: 'pending' }), job('r1', { status: 'running' }), job('r2', { status: 'running' }), job('z1', { status: 'paused' })],
      total: 5n,
    }))
    const page = createJobsPage(() => {})
    await page.reload()
    page.landData({ jobs: page.jobs, total: page.total })
    page.togglePage()
    return page
  }

  test('bulk delete holds running, waiting, retrying and paused jobs back by default', async () => {
    const page = await mixed()
    page.startBulk('delete')
    const c = page.confirm as { ids: string[]; activeIds: string[]; activeSummary: string }
    expect(c.ids.sort()).toEqual(['p1', 'p2'])
    expect(c.activeIds.sort()).toEqual(['r1', 'r2', 'z1'])
    expect(c.activeSummary).toBe('2 running, 1 paused')
    fake.bulkDeleteJobs.mockResolvedValue({ count: 2, skipped: [] })
    page.confirmBulk()
    await vi.waitFor(() => expect(fake.bulkDeleteJobs).toHaveBeenCalled())
    expect(fake.bulkDeleteJobs.mock.calls[0][0].ids.sort()).toEqual(['p1', 'p2'])
  })

  test('only the explicit opt-in sends the running jobs too', async () => {
    const page = await mixed()
    page.startBulk('delete')
    fake.bulkDeleteJobs.mockResolvedValue({ count: 5, skipped: [] })
    page.confirmBulk(true)
    await vi.waitFor(() => expect(fake.bulkDeleteJobs).toHaveBeenCalled())
    expect(fake.bulkDeleteJobs.mock.calls[0][0].ids.sort()).toEqual(['p1', 'p2', 'r1', 'r2', 'z1'])
  })

  test('a selection of only running jobs has nothing to delete without the opt-in', async () => {
    fake.listJobs.mockImplementation(async () => ({ jobs: [job('r1', { status: 'running' })], total: 1n }))
    const page = createJobsPage(() => {})
    await page.reload()
    page.landData({ jobs: page.jobs, total: page.total })
    page.togglePage()
    page.startBulk('delete')
    page.confirmBulk(false)
    expect(fake.bulkDeleteJobs).not.toHaveBeenCalled()
  })
})

describe('job states are read when you confirm, not when the dialog opened (CTO 1)', () => {
  async function mixedPage() {
    fake.listJobs.mockImplementation(async () => ({
      jobs: [job('p1', { status: 'pending' }), job('p2', { status: 'pending' }), job('r1', { status: 'running' })],
      total: 3n,
    }))
    const page = createJobsPage(() => {})
    await page.reload()
    page.landData({ jobs: page.jobs, total: page.total })
    page.togglePage()
    return page
  }

  test('a pending job that started running between opening and confirming is excluded', async () => {
    const page = await mixedPage()
    page.startBulk('delete')
    expect((page.confirm as { ids: string[] }).ids.sort()).toEqual(['p1', 'p2'])
    // p1 is picked up by a worker while the dialog is open; the live refresh lands.
    page.landData({ jobs: [job('p1', { status: 'running' }), job('p2', { status: 'pending' }), job('r1', { status: 'running' })].map((j) => ({ ...j, createdAt: new Date(), startedAt: null, completedAt: null, deadLetteredAt: null })) as never, total: 3 })
    fake.bulkDeleteJobs.mockResolvedValue({ count: 1, skipped: [] })
    page.confirmBulk(false)
    await vi.waitFor(() => expect(fake.bulkDeleteJobs).toHaveBeenCalled())
    expect(fake.bulkDeleteJobs.mock.calls[0][0].ids).toEqual(['p2'])
  })

  test('an id whose state we do not hold is treated as active: excluded unless the reader opts in', async () => {
    const page = await mixedPage()
    page.toggleRow('ghost') // selected, never seen in any list
    page.startBulk('delete')
    const c = page.confirm as { ids: string[]; activeIds: string[]; activeSummary: string }
    expect(c.activeIds).toContain('ghost')
    expect(c.ids).not.toContain('ghost')
    expect(c.activeSummary).toMatch(/unknown state/)
    fake.bulkDeleteJobs.mockResolvedValue({ count: 2, skipped: [] })
    page.confirmBulk(false)
    await vi.waitFor(() => expect(fake.bulkDeleteJobs).toHaveBeenCalled())
    expect(fake.bulkDeleteJobs.mock.calls[0][0].ids).not.toContain('ghost')
  })

  test('with the opt-in the unknown id is sent too', async () => {
    const page = await mixedPage()
    page.toggleRow('ghost')
    page.startBulk('delete')
    fake.bulkDeleteJobs.mockResolvedValue({ count: 4, skipped: [] })
    page.confirmBulk(true)
    await vi.waitFor(() => expect(fake.bulkDeleteJobs).toHaveBeenCalled())
    expect(fake.bulkDeleteJobs.mock.calls[0][0].ids).toContain('ghost')
  })
})

describe('startup default at mount (CTO 1)', () => {
  beforeEach(() => vi.useFakeTimers())
  afterEach(() => vi.useRealTimers())
  const empty = () => fake.listJobs.mockResolvedValue({ jobs: [], total: 0n })

  test('a bare URL waits for stats, then opens on Needs attention and fetches once with that filter', async () => {
    empty()
    const page = createJobsPage(() => {})
    page.begin()
    expect(fake.listJobs).not.toHaveBeenCalled()
    statsBox.value = { totalFailed: 7, totalRunning: 1 }
    page.onStats()
    await vi.advanceTimersByTimeAsync(0)
    expect(page.filter.status).toBe('attention')
    expect(page.defaultNote).toBe('attention')
    expect(hash).toBe('#/jobs?status=attention')
    expect(fake.listJobs).toHaveBeenCalledTimes(1)
    expect(fake.listJobs.mock.calls[0][0].status).toBe('failed')
    page.dispose()
  })

  test('with nothing failed it opens on all=1 and says so', async () => {
    empty()
    statsBox.value = { totalFailed: 0, totalRunning: 1 }
    const page = createJobsPage(() => {})
    page.begin()
    expect(page.filter.all).toBe(true)
    expect(page.defaultNote).toBe('all')
    expect(hash).toBe('#/jobs?all=1')
    page.dispose()
  })

  test('no stats within 1.2s: it starts on the bare view, and a late answer does not rewrite it', async () => {
    empty()
    const page = createJobsPage(() => {})
    page.begin()
    await vi.advanceTimersByTimeAsync(1199)
    expect(fake.listJobs).not.toHaveBeenCalled()
    await vi.advanceTimersByTimeAsync(1)
    expect(fake.listJobs).toHaveBeenCalledTimes(1)
    expect(fake.listJobs.mock.calls[0][0].status).toBe('')
    expect(page.defaultNote).toBe('')
    statsBox.value = { totalFailed: 7, totalRunning: 1 }
    page.onStats()
    expect(page.filter.status).toBe('')
    expect(hash).toBe('')
    page.dispose()
  })

  test('a URL with a query is a request: it starts at once and is never rewritten', async () => {
    empty()
    hash = '#/jobs?status=paused'
    statsBox.value = { totalFailed: 7, totalRunning: 1 }
    const page = createJobsPage(() => {})
    page.begin()
    await vi.advanceTimersByTimeAsync(0)
    expect(fake.listJobs).toHaveBeenCalledTimes(1)
    expect(page.filter.status).toBe('paused')
    expect(page.defaultNote).toBe('')
    page.dispose()
  })
})

describe('a nav click before stats exist (CTO 1)', () => {
  test('the default is applied once when stats arrive, if the URL is still bare and the reader has not touched anything', async () => {
    const page = await loaded(3, 3, {}, '#/jobs?status=running')
    hash = '#/jobs'
    page.applyHash() // stats unknown: shown as it is
    expect(page.filter.status).toBe('')
    expect(page.defaultNote).toBe('')
    statsBox.value = { totalFailed: 7, totalRunning: 1 }
    page.onStats()
    expect(page.filter.status).toBe('attention')
    expect(page.defaultNote).toBe('attention')
    expect(hash).toBe('#/jobs?status=attention')
    // And only once: a later stats tick must not re-apply it over the reader's choice.
    page.update({ status: 'paused' }, 'push')
    page.onStats()
    expect(page.filter.status).toBe('paused')
  })

  test('not when the reader has already changed the filters', async () => {
    const page = await loaded(3, 3, {}, '#/jobs?status=running')
    hash = '#/jobs'
    page.applyHash()
    page.update({ queue: 'emails' }, 'typing')
    hash = '#/jobs' // still bare in the address bar
    statsBox.value = { totalFailed: 7, totalRunning: 1 }
    page.onStats()
    expect(page.filter.status).toBe('')
    expect(page.filter.queue).toBe('emails')
  })

  test('not when the URL is no longer bare', async () => {
    const page = await loaded(3, 3, {}, '#/jobs?status=running')
    hash = '#/jobs'
    page.applyHash()
    hash = '#/jobs?status=paused'
    statsBox.value = { totalFailed: 7, totalRunning: 1 }
    page.onStats()
    expect(page.filter.status).toBe('')
  })
})
