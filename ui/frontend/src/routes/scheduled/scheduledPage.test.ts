import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'

// The Scheduled controller's clock wiring: a next-run boundary that passes must be asked about once,
// not every second and not never, and a frozen page must not ask at all.

const fake = vi.hoisted(() => ({ listScheduledJobs: vi.fn(), watchEvents: vi.fn() }))
vi.mock('../../lib/client', () => ({ jobsClient: fake }))
const live = vi.hoisted(() => ({ frozen: false }))
vi.mock('../../lib/stores/liveEvents.svelte', () => ({
  liveFrozen: () => live.frozen,
  bindLive: () => () => {},
  routePollMs: () => 5000,
}))

import { createScheduledPage } from './scheduledPage.svelte'

const T0 = 1_800_000_000_000
const at = (ms: number) => ({ toDate: () => new Date(ms) })
const sched = (name: string, nextMs: number | null, over: Record<string, unknown> = {}) => ({
  name, schedule: '*/5 * * * *', queue: 'maintenance', nextRun: nextMs === null ? undefined : at(nextMs),
  lastRun: undefined, overdue: false, missedFires: 0n, expectedLastRun: undefined, neverFires: nextMs === null, ...over,
})

let hash = ''
let replaced: string[] = []
let clockNow = T0
beforeEach(() => {
  hash = ''
  replaced = []
  clockNow = T0
  live.frozen = false
  fake.listScheduledJobs.mockReset()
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

async function loaded(jobs: ReturnType<typeof sched>[], startHash = '') {
  hash = startHash
  fake.listScheduledJobs.mockImplementation(async () => ({ jobs }))
  const page = createScheduledPage({ now: () => clockNow })
  await page.reload()
  page.tick()
  return page
}

describe('a passed next-run boundary is refreshed for, once', () => {
  test('nothing is due: no extra read', async () => {
    const page = await loaded([sched('a', T0 + 60_000)])
    const reads = fake.listScheduledJobs.mock.calls.length
    clockNow = T0 + 30_000
    page.tick()
    page.tickDue()
    expect(fake.listScheduledJobs.mock.calls.length).toBe(reads)
  })

  test('the moment the boundary passes it asks, and a second tick for the same boundary does not', async () => {
    const page = await loaded([sched('a', T0 + 5_000)])
    const reads = fake.listScheduledJobs.mock.calls.length
    clockNow = T0 + 5_000
    page.tick()
    page.tickDue()
    await vi.waitFor(() => expect(fake.listScheduledJobs.mock.calls.length).toBe(reads + 1))
    // Let that read finish (the fake answers at once), so a second ask could not be a join with it in flight.
    await new Promise((r) => setTimeout(r, 0))
    await new Promise((r) => setTimeout(r, 0))
    clockNow = T0 + 6_000
    page.tick()
    page.tickDue()
    await new Promise((r) => setTimeout(r, 0))
    page.tickDue()
    await new Promise((r) => setTimeout(r, 0))
    // The server still reports the SAME next run (it has not moved on): the boundary is already
    // accounted for, so nothing is asked again.
    expect(fake.listScheduledJobs.mock.calls.length).toBe(reads + 1)
  })

  test('when the server moves next run on, the NEXT boundary is asked about too', async () => {
    const page = await loaded([sched('a', T0 + 5_000)])
    clockNow = T0 + 5_000
    page.tick()
    page.tickDue()
    fake.listScheduledJobs.mockImplementation(async () => ({ jobs: [sched('a', T0 + 10_000)] }))
    await page.reload()
    const reads = fake.listScheduledJobs.mock.calls.length
    clockNow = T0 + 10_000
    page.tick()
    page.tickDue()
    await vi.waitFor(() => expect(fake.listScheduledJobs.mock.calls.length).toBe(reads + 1))
  })

  test('a frozen page asks nothing, and still catches up once resumed', async () => {
    const page = await loaded([sched('a', T0 + 5_000)])
    const reads = fake.listScheduledJobs.mock.calls.length
    live.frozen = true
    clockNow = T0 + 9_000
    page.tick()
    page.tickDue()
    expect(fake.listScheduledJobs.mock.calls.length).toBe(reads)
    live.frozen = false
    page.tickDue()
    await vi.waitFor(() => expect(fake.listScheduledJobs.mock.calls.length).toBe(reads + 1))
  })

  test('a schedule with no future boundary is never due', async () => {
    const page = await loaded([sched('broken', null)])
    const reads = fake.listScheduledJobs.mock.calls.length
    clockNow = T0 + 999_999
    page.tick()
    page.tickDue()
    expect(fake.listScheduledJobs.mock.calls.length).toBe(reads)
  })
})

describe('the URL is the view', () => {
  test('a pasted link opens on its filters and sort', async () => {
    const page = await loaded([sched('cleanup', T0 + 1000), sched('digest', T0 + 2000, { queue: 'emails' })], '#/scheduled?queue=mail&sort=name%3Adesc')
    expect(page.view).toMatchObject({ queue: 'mail', sort: 'name', dir: 'desc' })
    expect(page.shown.map((r) => r.name)).toEqual(['digest'])
    expect(page.filtered).toBe(true)
  })

  test('typing writes once after the pause; the health filter and a header sort write at once', async () => {
    vi.useFakeTimers()
    const page = await loaded([sched('a', T0 + 1000)])
    page.setText('name', 'cl')
    page.setText('name', 'cle')
    expect(replaced).toEqual([])
    vi.advanceTimersByTime(300)
    expect(replaced).toEqual(['#/scheduled?name=cle'])
    page.setHealth('attention')
    expect(replaced.at(-1)).toBe('#/scheduled?name=cle&health=attention')
    page.sortBy('name')
    expect(replaced.at(-1)).toBe('#/scheduled?name=cle&health=attention&sort=name%3Aasc')
    page.sortBy('name')
    expect(page.view.dir).toBe('desc')
  })

  test('clearing filters keeps the sort and writes the shorter URL', async () => {
    const page = await loaded([sched('a', T0 + 1000)], '#/scheduled?name=x&health=attention&sort=name%3Adesc')
    page.clearFilters()
    expect(page.view).toMatchObject({ name: '', queue: '', health: '', sort: 'name', dir: 'desc' })
    expect(replaced.at(-1)).toBe('#/scheduled?sort=name%3Adesc')
    expect(page.filtered).toBe(false)
  })
})

describe('list state', () => {
  test('a later failure keeps the schedules and says refreshFailed; a first failure has no data', async () => {
    fake.listScheduledJobs.mockRejectedValue(new Error('[unavailable] down'))
    const page = createScheduledPage({ now: () => clockNow })
    await page.reload()
    expect(page.hasData).toBe(false)
    expect(page.refreshFailed).toBe(false)
    fake.listScheduledJobs.mockResolvedValue({ jobs: [sched('a', T0 + 1000)] })
    await page.reload()
    fake.listScheduledJobs.mockRejectedValue(new Error('[unavailable] down'))
    await page.reload()
    expect(page.refreshFailed).toBe(true)
    expect(page.all).toHaveLength(1)
  })
})
