import { beforeEach, describe, expect, test, vi } from 'vitest'

// The Dashboard controller's per-queue sparklines: each queue's series must come from ITS OWN request.

const fake = vi.hoisted(() => ({ getStatsHistory: vi.fn(), listJobs: vi.fn() }))
vi.mock('../../lib/client', () => ({ jobsClient: fake }))
const store = vi.hoisted(() => ({ value: null as unknown }))
vi.mock('../../lib/stores/stats.svelte', () => ({
  stats: store,
  error: { value: null },
  lastUpdated: { value: 0 },
  reload: () => Promise.resolve(),
  start: () => {},
  stop: () => {},
}))
vi.mock('../../lib/stores/liveEvents.svelte', () => ({
  liveFrozen: () => false,
  routePollMs: () => 5000,
  bindLive: () => () => {},
  isJobEvent: () => true,
  isJobOrQueueEvent: () => true,
}))

import { createDashboardPage } from './dashboardPage.svelte'

const T = 1_800_000_000_000
const point = (i: number, value: number) => ({ timestamp: { toDate: () => new Date(T + i * 60_000) }, value: BigInt(value) })
const queue = (name: string, pending: number) => ({ name, pending, running: 0, completed: 0, failed: 0, paused: 0, retrying: 0, waiting: 0, cancelled: 0, isPaused: false, oldestPendingAt: null, total: pending })

// Each queue has its own recognisable series (its base value), the fleet-wide one is different again.
const series: Record<string, number> = { '': 1000, alpha: 10, beta: 20, gamma: 30 }

beforeEach(() => {
  fake.getStatsHistory.mockReset()
  fake.getStatsHistory.mockImplementation(async (req: { queue?: string }) => {
    const base = series[req.queue ?? ''] ?? 0
    return { completed: [point(0, base), point(1, base + 1)], failed: [point(0, 0), point(1, 0)] }
  })
  store.value = { queues: [queue('alpha', 3), queue('beta', 2), queue('gamma', 1)] }
})

describe('top-queue sparklines', () => {
  test('each queue draws the series of its own GetStatsHistory request, not the fleet\'s and not another queue\'s', async () => {
    const page = createDashboardPage()
    await page.refreshHistory()
    expect(page.sparklines).toEqual({ alpha: [10, 11], beta: [20, 21], gamma: [30, 31] })
    // One fleet-wide request (for the chart) plus one per top queue, each asked for BY NAME.
    const asked = fake.getStatsHistory.mock.calls.map((c) => c[0].queue)
    expect(asked.sort()).toEqual(['', 'alpha', 'beta', 'gamma'])
  })

  test('the chart itself is the fleet-wide (or selected-queue) series, apart from the sparklines', async () => {
    const page = createDashboardPage()
    page.setChartQueue('beta')
    await page.refreshHistory()
    expect(page.history.completed).toEqual([20, 21])
    expect(page.sparklines.alpha).toEqual([10, 11])
  })

  test('the period asked is the period chosen, for the chart and for every sparkline', async () => {
    const page = createDashboardPage()
    page.setPeriod('24h')
    await page.refreshHistory()
    expect(fake.getStatsHistory.mock.calls.every((c) => c[0].period === '24h')).toBe(true)
  })

  test('before the queues are known there is nothing to ask per queue, and the key says so', async () => {
    store.value = { queues: [] }
    const page = createDashboardPage()
    expect(page.topKey).toBe('')
    await page.refreshHistory()
    expect(page.sparklines).toEqual({})
    expect(fake.getStatsHistory.mock.calls.map((c) => c[0].queue)).toEqual([''])
  })

  test('the set of top queues is the key the page re-asks on: a new queue changes it', () => {
    const page = createDashboardPage()
    const before = page.topKey
    store.value = { queues: [queue('alpha', 3), queue('beta', 2), queue('gamma', 1), queue('delta', 9)] }
    expect(page.topKey).not.toBe(before)
    expect(page.topKey.startsWith('delta')).toBe(true)
  })

  test('failures are asked newest-failure-first, five of them', async () => {
    fake.listJobs.mockResolvedValue({ jobs: [], total: 0n })
    const page = createDashboardPage()
    await page.reloadFailures()
    expect(fake.listJobs).toHaveBeenCalledWith({ status: 'failed', page: 1, limit: 5, sortKey: 'completed_at', sortDir: 'desc' }, expect.anything())
  })
})
