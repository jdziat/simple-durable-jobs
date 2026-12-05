import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'
import { Code, ConnectError } from '@connectrpc/connect'

// The controller's rules: a missing job is terminal (one request, no loop), a running job
// polls, Back keeps the list the reader had, and a confirmed action closes the confirm.

const fake = vi.hoisted(() => ({
  listJobs: vi.fn(),
  getJob: vi.fn(),
  getWorkflow: vi.fn(),
  retryJob: vi.fn(),
  pauseJob: vi.fn(),
  resumeJob: vi.fn(),
  cancelJob: vi.fn(),
  deleteJob: vi.fn(),
  watchEvents: vi.fn(),
}))
vi.mock('../../lib/client', () => ({ jobsClient: fake }))

import { createJobPage } from './jobPage.svelte'
import { liveEvents } from '../../lib/stores/liveEvents.svelte'
import { toast } from '../../lib/stores/toast.svelte'
import { createBackNav } from '../../lib/backNav'

const ts = (s = 0) => ({ toDate: () => new Date(Date.parse('2026-12-04T10:00:00Z') + s * 1000) })
const protoJob = (over: Record<string, unknown> = {}) => ({
  id: 'j1', type: 'SendEmail', queue: 'default', status: 'completed', priority: 0, attempt: 1, maxRetries: 3,
  args: new Uint8Array(), result: new Uint8Array(), lastError: '', createdAt: ts(), metadata: {}, ...over,
})
const flush = async () => { for (let i = 0; i < 6; i++) await Promise.resolve() }

beforeEach(() => {
  vi.useFakeTimers()
  for (const f of Object.values(fake)) f.mockReset()
  fake.getWorkflow.mockResolvedValue({ root: undefined, fanOuts: [], children: [], truncated: false })
  fake.listJobs.mockResolvedValue({ jobs: [], total: 0n })
  fake.watchEvents.mockImplementation(() => (async function* () { await new Promise(() => {}) })())
})
afterEach(() => {
  vi.useRealTimers()
})

async function mounted(id: string, navigate = vi.fn(), nav = createBackNav(null)) {
  const page = createJobPage(id, navigate, nav)
  const stop = page.start()
  await vi.advanceTimersByTimeAsync(0)
  await flush()
  return { page, stop, navigate }
}

describe('not found is terminal', () => {
  test('a NotFound error shows not-found and asks the server exactly once, however long the page stays open', async () => {
    fake.getJob.mockRejectedValue(new ConnectError('no such job', Code.NotFound))
    const { page, stop } = await mounted('ghost')
    expect(page.notFound).toBe(true)
    expect(page.error).toBeNull()
    await vi.advanceTimersByTimeAsync(60_000)
    expect(fake.getJob).toHaveBeenCalledTimes(1)
    stop()
  })

  test('an id the server refuses outright (invalid_argument: not a uuid) can never name a job: not found, once', async () => {
    fake.getJob.mockRejectedValue(new ConnectError('invalid job id', Code.InvalidArgument))
    const { page, stop } = await mounted('not-a-uuid')
    expect(page.notFound).toBe(true)
    expect(page.error).toBeNull()
    await vi.advanceTimersByTimeAsync(60_000)
    expect(fake.getJob).toHaveBeenCalledTimes(1)
    stop()
  })

  test('an empty answer (the demo and older servers) is also not found, and also not polled', async () => {
    fake.getJob.mockResolvedValue({ job: undefined, checkpoints: [] })
    const { page, stop } = await mounted('ghost')
    expect(page.notFound).toBe(true)
    await vi.advanceTimersByTimeAsync(60_000)
    expect(fake.getJob).toHaveBeenCalledTimes(1)
    stop()
  })

  test('a server failure is an error (not "not found") and is not retried in a loop', async () => {
    fake.getJob.mockRejectedValue(new ConnectError('boom', Code.Internal))
    const { page, stop } = await mounted('j1')
    expect(page.notFound).toBe(false)
    expect(page.error).toContain('boom')
    await vi.advanceTimersByTimeAsync(60_000)
    expect(fake.getJob).toHaveBeenCalledTimes(1)
    stop()
  })
})

describe('polling follows the job state', () => {
  test('a running job is re-read every few seconds', async () => {
    fake.getJob.mockResolvedValue({ job: protoJob({ status: 'running', startedAt: ts() }), checkpoints: [] })
    const { stop } = await mounted('j1')
    expect(fake.getJob).toHaveBeenCalledTimes(1)
    await vi.advanceTimersByTimeAsync(3100)
    expect(fake.getJob.mock.calls.length).toBeGreaterThanOrEqual(2)
    stop()
  })

  test('once the job settles the loop stops', async () => {
    fake.getJob.mockResolvedValueOnce({ job: protoJob({ status: 'running', startedAt: ts() }), checkpoints: [] })
    fake.getJob.mockResolvedValue({ job: protoJob({ status: 'completed' }), checkpoints: [] })
    const { page, stop } = await mounted('j1')
    await vi.advanceTimersByTimeAsync(3100)
    await flush()
    expect(page.status).toBe('completed')
    const calls = fake.getJob.mock.calls.length
    await vi.advanceTimersByTimeAsync(60_000)
    expect(fake.getJob.mock.calls.length).toBe(calls)
    stop()
  })

  test('a completed job is read once', async () => {
    fake.getJob.mockResolvedValue({ job: protoJob(), checkpoints: [] })
    const { stop } = await mounted('j1')
    await vi.advanceTimersByTimeAsync(60_000)
    expect(fake.getJob).toHaveBeenCalledTimes(1)
    stop()
  })

  test('disposing leaves no timers and no further requests', async () => {
    fake.getJob.mockResolvedValue({ job: protoJob({ status: 'running', startedAt: ts() }), checkpoints: [] })
    const { stop } = await mounted('j1')
    stop()
    const calls = fake.getJob.mock.calls.length
    await vi.advanceTimersByTimeAsync(60_000)
    expect(fake.getJob.mock.calls.length).toBe(calls)
  })
})

describe('actions and confirms', () => {
  async function failedJob() {
    fake.getJob.mockResolvedValue({ job: protoJob({ status: 'failed', lastError: 'boom' }), checkpoints: [] })
    return mounted('j1')
  }

  test('Retry runs at once, with no dialog', async () => {
    fake.retryJob.mockResolvedValue({})
    const { page, stop } = await failedJob()
    page.request('retry')
    await flush()
    expect(page.confirm).toBeNull()
    expect(fake.retryJob).toHaveBeenCalledWith({ id: 'j1' })
    stop()
  })

  test('Delete, Cancel and Requeue only open a confirm; nothing is sent until it is confirmed', async () => {
    const { page, stop } = await failedJob()
    for (const kind of ['delete', 'cancel', 'requeue'] as const) {
      page.request(kind)
      expect(page.confirm).toBe(kind)
      page.cancelConfirm()
      expect(page.confirm).toBeNull()
    }
    expect(fake.deleteJob).not.toHaveBeenCalled()
    expect(fake.cancelJob).not.toHaveBeenCalled()
    expect(fake.retryJob).not.toHaveBeenCalled()
    stop()
  })

  test('a confirmed delete leaves for the list the reader had, and closes the confirm', async () => {
    fake.deleteJob.mockResolvedValue({})
    const { page, stop, navigate } = await failedJob()
    page.request('delete')
    await page.confirmNow()
    expect(fake.deleteJob).toHaveBeenCalledWith({ id: 'j1' })
    expect(navigate).toHaveBeenCalledWith(page.listHash())
    expect(page.confirm).toBeNull()
    stop()
  })

  test('a failed delete stays on the page and closes the confirm', async () => {
    fake.deleteJob.mockRejectedValue(new Error('job has children'))
    const { page, stop, navigate } = await failedJob()
    page.request('delete')
    await page.confirmNow()
    expect(navigate).not.toHaveBeenCalled()
    expect(page.confirm).toBeNull()
    stop()
  })

  test('a second confirm click while the first is running sends one request', async () => {
    let finish!: () => void
    fake.cancelJob.mockImplementation(() => new Promise<void>((r) => { finish = r }))
    fake.getJob.mockResolvedValue({ job: protoJob({ status: 'running', startedAt: ts() }), checkpoints: [] })
    const { page, stop } = await mounted('j1')
    page.request('cancel')
    const first = page.confirmNow()
    void page.confirmNow()
    expect(page.confirmBusy).toBe(true)
    page.cancelConfirm()
    expect(page.confirm).toBe('cancel')
    finish()
    await first
    expect(fake.cancelJob).toHaveBeenCalledTimes(1)
    expect(page.confirm).toBeNull()
    stop()
  })
})

describe('Back keeps the list the reader had', () => {
  function memory() {
    const data: Record<string, string> = {}
    return { getItem: (k: string) => data[k] ?? null, setItem: (k: string, v: string) => { data[k] = v } }
  }

  test('through history when the list is right behind it', async () => {
    const back = vi.fn()
    vi.stubGlobal('window', { history: { back }, location: { hash: '' } })
    fake.getJob.mockResolvedValue({ job: protoJob(), checkpoints: [] })
    const nav = createBackNav(memory())
    const { page, stop, navigate } = await mounted('j1', vi.fn(), nav)
    nav.note('http://x/#/jobs?status=failed&queue=emails')
    page.goBack()
    expect(back).toHaveBeenCalledTimes(1)
    expect(navigate).not.toHaveBeenCalled()
    vi.unstubAllGlobals()
    stop()
  })

  test('otherwise by opening the list with the filters last seen, not a bare #/jobs', async () => {
    fake.getJob.mockResolvedValue({ job: protoJob(), checkpoints: [] })
    const nav = createBackNav(memory())
    const { page, stop, navigate } = await mounted('j1', vi.fn(), nav)
    nav.note('http://x/#/jobs?status=failed&queue=emails')
    nav.note('http://x/#/jobs/other')
    page.goBack()
    expect(navigate).toHaveBeenCalledWith('#/jobs?status=failed&queue=emails')
    stop()
  })

  test('the Jobs breadcrumb carries the same list, and a confirmed delete returns to it', async () => {
    fake.getJob.mockResolvedValue({ job: protoJob({ status: 'failed' }), checkpoints: [] })
    fake.deleteJob.mockResolvedValue({})
    const nav = createBackNav(memory())
    nav.note('http://x/#/jobs?status=paused')
    const { page, stop, navigate } = await mounted('j1', vi.fn(), nav)
    expect(page.crumbs[0].href).toBe('#/jobs?status=paused')
    page.request('delete')
    await page.confirmNow()
    expect(navigate).toHaveBeenCalledWith('#/jobs?status=paused')
    stop()
  })

  test('with nothing remembered the list is bare', async () => {
    fake.getJob.mockResolvedValue({ job: protoJob(), checkpoints: [] })
    const { page, stop } = await mounted('j1')
    expect(page.listHash()).toBe('#/jobs')
    stop()
  })
})

describe('one request per action (double click guard)', () => {
  async function runningJob() {
    fake.getJob.mockResolvedValue({ job: protoJob({ status: 'running', startedAt: ts() }), checkpoints: [] })
    return mounted('j1')
  }

  test.each([
    ['retry', 'retryJob', 'failed'],
    ['pause', 'pauseJob', 'running'],
    ['resume', 'resumeJob', 'paused'],
  ] as const)('%s clicked twice sends one request, and the bar is busy until it lands', async (kind, rpc, status) => {
    let finish!: () => void
    fake[rpc].mockImplementation(() => new Promise<void>((r) => { finish = r }))
    fake.getJob.mockResolvedValue({ job: protoJob({ status, startedAt: ts() }), checkpoints: [] })
    const { page, stop } = await mounted('j1')
    page.request(kind)
    page.request(kind)
    expect(fake[rpc]).toHaveBeenCalledTimes(1)
    expect(page.acting).toBe(kind)
    finish()
    await flush()
    expect(page.acting).toBeNull()
    page.request(kind)
    expect(fake[rpc]).toHaveBeenCalledTimes(2)
    stop()
  })

  test('a different action while one is running is ignored too', async () => {
    fake.pauseJob.mockImplementation(() => new Promise(() => {}))
    const { page, stop } = await runningJob()
    page.request('pause')
    page.request('resume')
    expect(fake.resumeJob).not.toHaveBeenCalled()
    stop()
  })

  test('a failed action releases the guard so it can be tried again', async () => {
    fake.retryJob.mockRejectedValueOnce(new Error('nope')).mockResolvedValue({})
    fake.getJob.mockResolvedValue({ job: protoJob({ status: 'failed' }), checkpoints: [] })
    const { page, stop } = await mounted('j1')
    page.request('retry')
    await flush()
    expect(page.acting).toBeNull()
    page.request('retry')
    expect(fake.retryJob).toHaveBeenCalledTimes(2)
    stop()
  })
})

describe('a failed refresh keeps the last good page (CTO)', () => {
  test('one transient failure on a running job leaves the job on screen, flagged, and not "unavailable"', async () => {
    fake.getJob.mockResolvedValueOnce({ job: protoJob({ status: 'running', startedAt: ts() }), checkpoints: [] })
    fake.getJob.mockRejectedValue(new ConnectError('blip', Code.Unavailable))
    const { page, stop } = await mounted('j1')
    expect(page.refreshFailed).toBe(false)
    await vi.advanceTimersByTimeAsync(3100)
    await flush()
    expect(page.error).toContain('blip')
    expect(page.job?.id).toBe('j1')
    expect(page.refreshFailed).toBe(true)
    expect(page.notFound).toBe(false)
    expect(page.lastUpdated).toBeGreaterThan(0)
    stop()
  })

  test('the next good read clears the flag', async () => {
    fake.getJob.mockResolvedValueOnce({ job: protoJob({ status: 'running', startedAt: ts() }), checkpoints: [] })
    fake.getJob.mockRejectedValueOnce(new ConnectError('blip', Code.Unavailable))
    fake.getJob.mockResolvedValue({ job: protoJob({ status: 'running', startedAt: ts() }), checkpoints: [] })
    const { page, stop } = await mounted('j1')
    await vi.advanceTimersByTimeAsync(3100)
    await flush()
    expect(page.refreshFailed).toBe(true)
    await vi.advanceTimersByTimeAsync(3100)
    await flush()
    expect(page.refreshFailed).toBe(false)
    stop()
  })

  test('a failure before any data is a plain error, not a stale page', async () => {
    fake.getJob.mockRejectedValue(new ConnectError('boom', Code.Internal))
    const { page, stop } = await mounted('j1')
    expect(page.job).toBeNull()
    expect(page.refreshFailed).toBe(false)
    expect(page.error).not.toBeNull()
    stop()
  })
})

describe('similar failures and siblings (D13)', () => {
  test('the count comes from ListJobs scoped to the type and the failed status, and reaches the link', async () => {
    fake.listJobs.mockResolvedValue({ jobs: [], total: 7n })
    fake.getJob.mockResolvedValue({ job: protoJob({ type: 'SendEmail' }), checkpoints: [] })
    const { page, stop } = await mounted('j1')
    expect(fake.listJobs).toHaveBeenCalledWith({ status: 'failed', type: 'SendEmail', page: 1, limit: 1 }, expect.anything())
    expect(page.relations?.similarFailed?.label).toBe('Failed SendEmail jobs (7)')
    stop()
  })

  test('the count is read once, not on every poll of a running job', async () => {
    fake.getJob.mockResolvedValue({ job: protoJob({ status: 'running', startedAt: ts() }), checkpoints: [] })
    const { stop } = await mounted('j1')
    await vi.advanceTimersByTimeAsync(9500)
    expect(fake.getJob.mock.calls.length).toBeGreaterThanOrEqual(3)
    expect(fake.listJobs).toHaveBeenCalledTimes(1)
    stop()
  })

  test('a count that cannot be read leaves the link without one', async () => {
    fake.listJobs.mockRejectedValue(new Error('slow'))
    fake.getJob.mockResolvedValue({ job: protoJob({ type: 'SendEmail' }), checkpoints: [] })
    const { page, stop } = await mounted('j1')
    expect(page.relations?.similarFailed).toMatchObject({ label: 'Failed SendEmail jobs', count: null })
    expect(page.error).toBeNull()
    stop()
  })

  test('failed jobs in the same workflow are listed without this job itself', async () => {
    const wf = (id: string, status: string) => protoJob({ id, status })
    fake.getJob.mockResolvedValue({ job: protoJob({ id: 'c1', status: 'failed', parentJobId: 'root', rootJobId: 'root' }), checkpoints: [] })
    fake.getWorkflow.mockResolvedValue({ root: wf('root', 'running'), fanOuts: [], children: [wf('c1', 'failed'), wf('c2', 'failed'), wf('c3', 'completed')], truncated: false })
    const { page, stop } = await mounted('c1')
    expect(page.failedInWorkflow.map((j) => j.id)).toEqual(['c2'])
    stop()
  })
})

describe('switching confirms', () => {
  test('"Cancel the job first" moves from the delete confirm to the cancel confirm, and nothing is sent', async () => {
    fake.getJob.mockResolvedValue({ job: protoJob({ status: 'running', startedAt: ts() }), checkpoints: [] })
    const { page, stop } = await mounted('j1')
    page.request('delete')
    page.switchConfirm('cancel')
    expect(page.confirm).toBe('cancel')
    expect(fake.deleteJob).not.toHaveBeenCalled()
    expect(fake.cancelJob).not.toHaveBeenCalled()
    stop()
  })
})

describe('frozen, then an explicit action, then the page refreshes (F1)', () => {
  test('while live updates are frozen a running job is not polled, but Retry/Pause still re-read the job', async () => {
    fake.getJob.mockResolvedValue({ job: protoJob({ status: 'running', startedAt: ts() }), checkpoints: [] })
    fake.pauseJob.mockResolvedValue({})
    const { page, stop } = await mounted('j1')
    liveEvents.setPaused(true)
    try {
      const before = fake.getJob.mock.calls.length
      await vi.advanceTimersByTimeAsync(20_000)
      expect(fake.getJob.mock.calls.length).toBe(before)

      // The reader asked for this action, so its refresh goes through even though lists are frozen.
      page.request('pause')
      await flush()
      await vi.advanceTimersByTimeAsync(0)
      await flush()
      expect(fake.pauseJob).toHaveBeenCalledTimes(1)
      expect(fake.getJob.mock.calls.length).toBeGreaterThan(before)
    } finally {
      liveEvents.setPaused(false)
      stop()
    }
  })
})

describe('no raw RPC codes in toasts', () => {
  test('a failed action says what failed, without the bracketed code', async () => {
    const seen: string[] = []
    const spy = vi.spyOn(toast, 'push').mockImplementation((t) => { seen.push(t.msg) ; return 0 as never })
    fake.getJob.mockResolvedValue({ job: protoJob({ status: 'failed' }), checkpoints: [] })
    fake.retryJob.mockRejectedValue(new ConnectError('blip', Code.Unavailable))
    const { page, stop } = await mounted('j1')
    page.request('retry')
    await flush()
    expect(seen).toEqual(["Couldn't retry job: blip"])
    expect(seen.join(' ')).not.toMatch(/\[unavailable\]/)
    spy.mockRestore()
    stop()
  })

  test('a failed refresh does not toast at all: the stale strip is the durable state', async () => {
    const seen: string[] = []
    const spy = vi.spyOn(toast, 'push').mockImplementation((t) => { seen.push(t.msg); return 0 as never })
    fake.getJob.mockResolvedValueOnce({ job: protoJob({ status: 'running', startedAt: ts() }), checkpoints: [] })
    fake.getJob.mockRejectedValue(new ConnectError('blip', Code.Unavailable))
    const { stop } = await mounted('j1')
    await vi.advanceTimersByTimeAsync(3100)
    await flush()
    expect(seen).toEqual([])
    spy.mockRestore()
    stop()
  })
})
