// The Dashboard controller: what is fetched and when. The verdict, census and failure rules live in
// lib/dashboardModel.ts; the route and its sections only render.

import { jobsClient } from '../../lib/client'
import {
  deriveVerdict,
  FAILURE_ROWS,
  oldestPendingQueue,
  recentFailures,
  throughputPerMinute,
  topQueues,
  type FailureRow,
} from '../../lib/dashboardModel'
import { mergeHistory, type HistorySeries, type Period } from '../../lib/dashboardHistory'
import { HOT_STATS_SETTLE_MS } from '../../lib/statusStrip'
import { queueJobsHref } from '../../lib/queuesModel'
import { createClock } from '../../lib/stores/clock.svelte'
import { bindLive, isJobEvent, isJobOrQueueEvent, liveFrozen, routePollMs } from '../../lib/stores/liveEvents.svelte'
import { createResource } from '../../lib/stores/resource.svelte'
import { error as statsError, lastUpdated, reload as reloadStats, start as startStats, stats, stop as stopStats } from '../../lib/stores/stats.svelte'

export interface FailuresData {
  rows: FailureRow[]
  total: number
}

type HistoryData = { history: HistorySeries; sparklines: Record<string, number[]> }

export function createDashboardPage() {
  const clock = createClock(1000)
  let period = $state<Period>('1h')
  let chartQueue = $state('')

  // The chart's period/queue and the top-queue list are read when the request is made, so a restart
  // after a selector change asks the new question.
  const historyRes = createResource<HistoryData>({
    fetcher: async (signal) => {
      // Captured before any await: the top queues come from live stats and can change while the
      // requests are in flight, which would pair a response with the wrong queue's name.
      const askedPeriod = period
      const names = topQueues(stats.value?.queues ?? []).map((q) => q.name)
      const [main, ...perQueue] = await Promise.all([
        jobsClient.getStatsHistory({ period: askedPeriod, queue: chartQueue }, { signal }),
        ...names.map((name) => jobsClient.getStatsHistory({ period: askedPeriod, queue: name }, { signal })),
      ])
      return {
        history: mergeHistory(main.completed, main.failed),
        sparklines: Object.fromEntries(
          perQueue.map((h, i) => {
            const merged = mergeHistory(h.completed, h.failed)
            return [names[i] ?? '', merged.completed.map((v, k) => v + merged.failed[k])]
          }).filter(([name]) => name !== ''),
        ),
      }
    },
    intervalMs: routePollMs,
    settleAfterMs: HOT_STATS_SETTLE_MS,
    frozen: liveFrozen,
  })

  const failuresRes = createResource<FailuresData>({
    fetcher: async (signal) => {
      // "failed" on the server includes dead-lettered jobs; completed_at is when they failed (see
      // recentFailures), so the server's own order is "newest failure first".
      const response = await jobsClient.listJobs(
        { status: 'failed', page: 1, limit: FAILURE_ROWS, sortKey: 'completed_at', sortDir: 'desc' },
        { signal },
      )
      return { rows: recentFailures(response.jobs), total: Number(response.total) }
    },
    intervalMs: routePollMs,
    settleAfterMs: HOT_STATS_SETTLE_MS,
    frozen: liveFrozen,
  })

  const history = (): HistorySeries => historyRes.data?.history ?? { completed: [], failed: [], labels: [] }
  // The queue holding the figure the verdict reports. The age is the MINIMUM eligibility time over due pending
  // jobs, which no single ListJobs query can name (a future-scheduled or backing-off job can be older by
  // creation), so the page links to that queue's pending list and never to one job beside the age.
  const oldestQueue = () => oldestPendingQueue(stats.value)?.queue ?? ''
  const oldestHref = () => (oldestQueue() ? queueJobsHref(oldestQueue(), 'pending') : undefined)
  // Top queues by backlog, by name: the sparklines are asked per name, so they are asked again when the set changes.
  const topKey = () => topQueues(stats.value?.queues ?? []).map((q) => q.name).join('\u0000')

  function setPeriod(next: Period) {
    period = next
    void historyRes.refresh({ restart: true })
  }

  function setChartQueue(next: string) {
    chartQueue = next
    void historyRes.refresh({ restart: true })
  }

  /** Reload everything the page shows (the failed-load page and the stale strip both call this). */
  function reloadAll(): Promise<unknown> {
    return Promise.allSettled([reloadStats(), historyRes.refresh({ restart: true }), failuresRes.refresh({ restart: true })])
  }

  /** Start polling and subscribe to events; returns the cleanup. */
  function start(): () => void {
    startStats()
    clock.start()
    historyRes.start()
    failuresRes.start()
    const unbind = [
      bindLive(historyRes, isJobOrQueueEvent, 500),
      bindLive(failuresRes, isJobEvent, 500),
    ]
    return () => {
      for (const off of unbind) off()
      historyRes.dispose()
      failuresRes.dispose()
      clock.stop()
      stopStats()
    }
  }

  return {
    start,
    reloadAll,
    setPeriod,
    setChartQueue,
    oldestHref,
    refreshHistory: () => historyRes.refresh({ restart: true }),
    get period() { return period },
    get chartQueue() { return chartQueue },
    get snapshot() { return stats.value },
    get statsError() { return statsError.value },
    get verdict() {
      return deriveVerdict(stats.value, clock.now, { error: statsError.value !== null, lastUpdated: lastUpdated.value }, { oldestHref: oldestHref() })
    },
    get history() { return history() },
    get sparklines() { return historyRes.data?.sparklines ?? {} },
    get historyError() { return historyRes.error },
    get throughput() { return throughputPerMinute(history(), period) },
    get failures() { return failuresRes.data },
    get failuresLoading() { return failuresRes.loading },
    get failuresError() { return failuresRes.error },
    reloadFailures: () => failuresRes.refresh({ restart: true, foreground: true }),
    get oldestQueue() { return oldestQueue() },
    get topKey() { return topKey() },
    get tick() { return clock.now },
  }
}

export type DashboardPage = ReturnType<typeof createDashboardPage>
