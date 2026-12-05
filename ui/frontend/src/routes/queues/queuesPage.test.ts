import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'

// The Queues controller's wiring: what a pause, a retry-all and a purge actually send, when, and
// what they refuse. The client is faked so a test decides when each request answers.

const fake = vi.hoisted(() => ({
  listQueues: vi.fn(),
  listJobs: vi.fn(),
  pauseQueue: vi.fn(),
  resumeQueue: vi.fn(),
  purgeQueue: vi.fn(),
  bulkRetryJobs: vi.fn(),
  watchEvents: vi.fn(),
}))
vi.mock('../../lib/client', () => ({ jobsClient: fake }))
const pushed = vi.hoisted(() => [] as { kind: string; msg: string }[])
vi.mock('../../lib/stores/toast.svelte', () => ({ toast: { push: (t: { kind: string; msg: string }) => pushed.push(t) } }))

import { createQueuesPage } from './queuesPage.svelte'

const queue = (name: string, over: Record<string, unknown> = {}) => ({
  name, pending: 1n, running: 0n, completed: 5n, failed: 0n, paused: 0n, retrying: 0n, waiting: 0n, cancelled: 0n, isPaused: false, ...over,
})
const job = (id: string, dead = false) => ({ id, deadLetteredAt: dead ? { toDate: () => new Date() } : undefined })
const ids = (n: number, p = 'j') => Array.from({ length: n }, (_, i) => `${p}${i}`)

function deferred<T>() {
  let resolve!: (v: T) => void
  let reject!: (e: unknown) => void
  const promise = new Promise<T>((res, rej) => { resolve = res; reject = rej })
  return { promise, resolve, reject }
}

let hash = ''
let replaced: string[] = []
beforeEach(() => {
  hash = ''
  replaced = []
  pushed.length = 0
  for (const f of Object.values(fake)) f.mockReset()
  vi.stubGlobal('window', {
    get location() { return { get hash() { return hash }, set hash(v: string) { hash = v } } },
    history: { state: null, replaceState: (_s: unknown, _t: string, url: string) => { hash = url; replaced.push(url) } },
    addEventListener: () => {},
    removeEventListener: () => {},
  })
})
afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

async function loaded(queues: ReturnType<typeof queue>[], startHash = '') {
  hash = startHash
  fake.listQueues.mockImplementation(async () => ({ queues }))
  const page = createQueuesPage()
  await page.reload()
  return page
}

describe('the URL is the view', () => {
  test('a pasted link opens on its filter and sort', async () => {
    const page = await loaded([queue('a'), queue('emails')], '#/queues?q=mail&sort=failed%3Aasc')
    expect(page.view).toEqual({ q: 'mail', sort: 'failed', dir: 'asc' })
    expect(page.shown.map((r) => r.name)).toEqual(['emails'])
  })

  test('typing writes the URL once, after the pause, as a replace (no history entry per key)', async () => {
    vi.useFakeTimers()
    const page = await loaded([queue('a')])
    page.setQuery('e')
    page.setQuery('em')
    expect(replaced).toEqual([])
    vi.advanceTimersByTime(300)
    expect(replaced).toEqual(['#/queues?q=em'])
  })

  test('a header click flips direction and writes at once; a Select pick opens in its natural direction', async () => {
    const page = await loaded([queue('a')])
    page.sortBy('failed')
    expect(page.view).toMatchObject({ sort: 'failed', dir: 'desc' })
    expect(replaced.at(-1)).toBe('#/queues?sort=failed%3Adesc')
    page.sortBy('failed')
    expect(page.view.dir).toBe('asc')
    page.pickSort('name:asc')
    expect(page.view).toMatchObject({ sort: 'name', dir: 'asc' })
    page.pickSort('attention:desc')
    expect(replaced.at(-1)).toBe('#/queues')
  })

  test('Back and Forward re-read the hash; the controller\'s own write does not loop', async () => {
    const page = await loaded([queue('a')])
    page.sortBy('pending')
    const before = page.view
    page.onHashChange()
    expect(page.view).toBe(before)
    hash = '#/queues?q=zzz'
    page.onHashChange()
    expect(page.view.q).toBe('zzz')
    hash = '#/jobs'
    page.onHashChange()
    expect(page.view.q).toBe('zzz')
  })
})

describe('pause and resume', () => {
  test('pause sends the queue name, says so, and re-reads the list', async () => {
    const page = await loaded([queue('emails')])
    fake.pauseQueue.mockResolvedValue({})
    const reads = fake.listQueues.mock.calls.length
    await page.setPaused('emails', true)
    expect(fake.pauseQueue).toHaveBeenCalledWith({ name: 'emails' })
    expect(fake.resumeQueue).not.toHaveBeenCalled()
    expect(pushed).toEqual([{ kind: 'ok', msg: 'queue "emails" paused' }])
    expect(fake.listQueues.mock.calls.length).toBe(reads + 1)
  })

  test('resume calls resume, not pause', async () => {
    const page = await loaded([queue('emails', { isPaused: true })])
    fake.resumeQueue.mockResolvedValue({})
    await page.setPaused('emails', false)
    expect(fake.resumeQueue).toHaveBeenCalledWith({ name: 'emails' })
    expect(fake.pauseQueue).not.toHaveBeenCalled()
  })

  test('a second click while the first is in flight sends nothing', async () => {
    const page = await loaded([queue('emails')])
    const slow = deferred<unknown>()
    fake.pauseQueue.mockReturnValue(slow.promise)
    const first = page.setPaused('emails', true)
    expect(page.isBusy('emails')).toBe(true)
    await page.setPaused('emails', true)
    expect(fake.pauseQueue).toHaveBeenCalledTimes(1)
    slow.resolve({})
    await first
    expect(page.isBusy('emails')).toBe(false)
  })

  test('a failure names the queue and drops the RPC code', async () => {
    const page = await loaded([queue('emails')])
    fake.pauseQueue.mockRejectedValue(new Error('[unavailable] db is down'))
    await page.setPaused('emails', true)
    expect(pushed).toEqual([{ kind: 'err', msg: `Couldn't pause queue "emails": db is down` }])
    expect(page.isBusy('emails')).toBe(false)
  })
})

describe('retry every failed job on a queue', () => {
  test('reads the ids first, sends nothing until confirmed, then sends exactly those ids', async () => {
    const page = await loaded([queue('emails', { failed: 3n })])
    fake.listJobs.mockResolvedValue({ jobs: [job('a'), job('b', true), job('c')] })
    await page.startRetry(page.all[0])
    expect(fake.listJobs).toHaveBeenCalledWith({ status: 'failed', queue: 'emails', page: 1, limit: 100 })
    expect(fake.bulkRetryJobs).not.toHaveBeenCalled()
    expect(page.confirm).toMatchObject({ kind: 'retry', queue: 'emails', plan: { ids: ['a', 'b', 'c'], failed: 2, deadLettered: 1 } })

    fake.bulkRetryJobs.mockResolvedValue({ count: 3, skipped: [] })
    await page.confirmNow()
    expect(fake.bulkRetryJobs).toHaveBeenCalledTimes(1)
    expect(fake.bulkRetryJobs.mock.calls[0][0]).toEqual({ ids: ['a', 'b', 'c'] })
    // The call carries an abort signal (30s), so a hung server cannot trap the dialog behind its busy state.
    expect(fake.bulkRetryJobs.mock.calls[0][1].signal).toBeInstanceOf(AbortSignal)
    expect(page.confirm).toBeNull()
    expect(pushed.at(-1)).toEqual({ kind: 'ok', msg: 'Retried 3 of 3 failed jobs on "emails"' })
  })

  test('walks one page per hundred, and stops at a short page', async () => {
    const page = await loaded([queue('emails', { failed: 250n })])
    fake.listJobs.mockImplementation(async (req: { page: number }) => ({ jobs: (req.page < 3 ? ids(100, `p${req.page}-`) : ids(50, 'p3-')).map((id) => job(id)) }))
    await page.startRetry(page.all[0])
    expect(fake.listJobs.mock.calls.map((c) => c[0].page)).toEqual([1, 2, 3])
    expect(page.confirm).toMatchObject({ kind: 'retry', plan: { ids: expect.any(Array) } })
    expect((page.confirm as { plan: { ids: string[] } }).plan.ids).toHaveLength(250)
  })

  test('more than one bulk call can take is refused with a reason, and nothing is read', async () => {
    const page = await loaded([queue('emails', { failed: 1001n })])
    await page.startRetry(page.all[0])
    expect(fake.listJobs).not.toHaveBeenCalled()
    expect(page.confirm).toBeNull()
    expect(pushed.at(-1)?.msg).toContain('1,000')
  })

  test('a queue with nothing failed any more says so and opens no confirm', async () => {
    const page = await loaded([queue('emails', { failed: 2n })])
    fake.listJobs.mockResolvedValue({ jobs: [] })
    await page.startRetry(page.all[0])
    expect(page.confirm).toBeNull()
    expect(pushed.at(-1)).toEqual({ kind: 'ok', msg: 'Nothing to retry on queue "emails"' })
  })

  test('skipped jobs are counted and the first reason is given in words', async () => {
    const page = await loaded([queue('emails', { failed: 2n })])
    fake.listJobs.mockResolvedValue({ jobs: [job('a'), job('b')] })
    await page.startRetry(page.all[0])
    fake.bulkRetryJobs.mockResolvedValue({ count: 1, skipped: [{ id: 'b', reason: 'not found' }] })
    await page.confirmNow()
    expect(pushed.at(-1)).toEqual({ kind: 'err', msg: 'Retried 1 of 2 failed jobs on "emails". 1 skipped: The job no longer exists.' })
  })

  test('a retry that times out says some jobs may have been retried, closes the dialog and re-reads the list', async () => {
    const page = await loaded([queue('emails', { failed: 2n })])
    fake.listJobs.mockResolvedValue({ jobs: [job('a'), job('b')] })
    await page.startRetry(page.all[0])
    fake.bulkRetryJobs.mockRejectedValue(new Error('[canceled] The operation was aborted due to timeout'))
    const reads = fake.listQueues.mock.calls.length
    await page.confirmNow()
    expect(pushed.at(-1)).toEqual({ kind: 'err', msg: 'Retry on "emails" took longer than 30s. Some of the 2 jobs may have been retried; the list was refreshed.' })
    expect(page.confirm).toBeNull()
    expect(page.confirmBusy).toBe(false)
    await vi.waitFor(() => expect(fake.listQueues.mock.calls.length).toBe(reads + 1))
  })

  test('any other retry failure also says some jobs may have been retried, and re-reads', async () => {
    const page = await loaded([queue('emails', { failed: 1n })])
    fake.listJobs.mockResolvedValue({ jobs: [job('a')] })
    await page.startRetry(page.all[0])
    fake.bulkRetryJobs.mockRejectedValue(new Error('[unavailable] db is down'))
    const reads = fake.listQueues.mock.calls.length
    await page.confirmNow()
    expect(pushed.at(-1)?.msg).toBe('Retry on "emails" failed: db is down. The job may have been retried; the list was refreshed.')
    await vi.waitFor(() => expect(fake.listQueues.mock.calls.length).toBe(reads + 1))
  })

  test('a failed read opens no confirm and frees the queue', async () => {
    const page = await loaded([queue('emails', { failed: 2n })])
    fake.listJobs.mockRejectedValue(new Error('[internal] boom'))
    await page.startRetry(page.all[0])
    expect(page.confirm).toBeNull()
    expect(page.isBusy('emails')).toBe(false)
    expect(pushed.at(-1)?.msg).toBe(`Couldn't read the failed jobs of "emails": boom`)
  })

  test('only one confirm at a time, and a second Retry while reading is ignored', async () => {
    const page = await loaded([queue('emails', { failed: 2n })])
    const slow = deferred<unknown>()
    fake.listJobs.mockReturnValue(slow.promise)
    const first = page.startRetry(page.all[0])
    await page.startRetry(page.all[0])
    expect(fake.listJobs).toHaveBeenCalledTimes(1)
    slow.resolve({ jobs: [job('a')] })
    await first
    await page.startRetry(page.all[0])
    expect(fake.listJobs).toHaveBeenCalledTimes(1)
  })
})

describe('purge', () => {
  test('the confirm carries the count it will delete; only confirming sends, with status and name', async () => {
    const page = await loaded([queue('emails', { failed: 4n, completed: 9n })])
    page.openPurge(page.all[0], 'failed')
    expect(page.confirm).toMatchObject({ kind: 'purge', status: 'failed', count: 4 })
    expect(fake.purgeQueue).not.toHaveBeenCalled()
    fake.purgeQueue.mockResolvedValue({ deleted: 4n })
    await page.confirmNow()
    expect(fake.purgeQueue).toHaveBeenCalledWith({ name: 'emails', status: 'failed' })
    expect(pushed.at(-1)).toEqual({ kind: 'ok', msg: 'deleted 4 failed jobs' })
    expect(page.confirm).toBeNull()
  })

  test('completed purge counts completed jobs', async () => {
    const page = await loaded([queue('emails', { failed: 4n, completed: 9n })])
    page.openPurge(page.all[0], 'completed')
    expect(page.confirm).toMatchObject({ status: 'completed', count: 9 })
  })

  test('while the call runs the dialog cannot be cancelled and a second confirm sends nothing', async () => {
    const page = await loaded([queue('emails', { failed: 4n })])
    page.openPurge(page.all[0], 'failed')
    const slow = deferred<unknown>()
    fake.purgeQueue.mockReturnValue(slow.promise)
    const run = page.confirmNow()
    expect(page.confirmBusy).toBe(true)
    page.cancelConfirm()
    expect(page.confirm).not.toBeNull()
    await page.confirmNow()
    expect(fake.purgeQueue).toHaveBeenCalledTimes(1)
    slow.resolve({ deleted: 4n })
    await run
    expect(page.confirmBusy).toBe(false)
  })

  test('cancel closes without sending', async () => {
    const page = await loaded([queue('emails', { failed: 4n })])
    page.openPurge(page.all[0], 'failed')
    page.cancelConfirm()
    expect(page.confirm).toBeNull()
    expect(fake.purgeQueue).not.toHaveBeenCalled()
  })

  test('a failed purge closes the dialog, says why, and frees the button', async () => {
    const page = await loaded([queue('emails', { failed: 4n })])
    page.openPurge(page.all[0], 'failed')
    fake.purgeQueue.mockRejectedValue(new Error('[internal] locked'))
    await page.confirmNow()
    expect(pushed.at(-1)).toEqual({ kind: 'err', msg: 'locked' })
    await vi.waitFor(() => expect(fake.listQueues.mock.calls.length).toBeGreaterThan(1))
    expect(page.confirm).toBeNull()
    expect(page.confirmBusy).toBe(false)
  })
})

describe('list state', () => {
  test('a failed first load has no data and an error; a later failure keeps the rows and says refreshFailed', async () => {
    fake.listQueues.mockRejectedValue(new Error('[unavailable] down'))
    const page = createQueuesPage()
    await page.reload()
    expect(page.hasData).toBe(false)
    expect(page.refreshFailed).toBe(false)
    expect(page.error).toBe('[unavailable] down')

    fake.listQueues.mockResolvedValue({ queues: [queue('a')] })
    await page.reload()
    expect(page.hasData).toBe(true)
    fake.listQueues.mockRejectedValue(new Error('[unavailable] down'))
    await page.reload()
    expect(page.refreshFailed).toBe(true)
    expect(page.all.map((r) => r.name)).toEqual(['a'])
  })

  test('totals cover every queue, not the filtered ones', async () => {
    const page = await loaded([queue('a', { failed: 1n }), queue('b', { failed: 2n })], '#/queues?q=a')
    expect(page.shown).toHaveLength(1)
    expect(page.totals.failed).toBe(3)
  })
})
