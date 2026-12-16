import { jobsClient } from '../client'
import { HOT_STATS_SETTLE_MS, POLL_INTERVAL_MS, STALE_AFTER_MS } from '../statusStrip'
import { bindLive, isJobOrQueueEvent } from './liveEvents.svelte'
import { createResource } from './resource.svelte'

export interface QueueStat {
  name: string
  pending: number
  running: number
  completed: number
  failed: number
  paused: number
  retrying: number
  waiting: number
  cancelled: number
  isPaused: boolean
  /** Epoch ms of this queue's oldest pending job; null when nothing is pending. */
  oldestPendingAt: number | null
  total: number
}

export interface StatsSnapshot {
  totalPending: number
  totalRunning: number
  totalCompleted: number
  totalFailed: number
  totalPaused: number
  totalRetrying: number
  totalWaiting: number
  totalCancelled: number
  activeWorkers: number
  /** Epoch ms of the oldest pending job across queues, from the same GetStats response; null when nothing is pending. */
  oldestPendingAt: number | null
  queues: QueueStat[]
}

// Stats drive the shell status strip, which must never go quiet: it keeps its own
// 5s poll even while the live stream is up (events only make it faster), and it
// is not frozen by "pause live updates", which freezes the routes' lists.
const resource = createResource<StatsSnapshot>({
  fetcher: async (signal) => mapStats(await jobsClient.getStats({}, { signal })),
  intervalMs: POLL_INTERVAL_MS,
  staleAfterMs: STALE_AFTER_MS,
  settleAfterMs: HOT_STATS_SETTLE_MS,
})

export const stats = { get value(): StatsSnapshot | null { return resource.data ?? null } }
export const lastUpdated = { get value(): number { return resource.lastUpdated } }
export const polling = { get value(): boolean { return resource.refreshing } }
export const error = { get value(): string | null { return resource.error } }

let consumers = 0
let unbind: (() => void) | null = null

function timestampMs(at: { toDate?: () => Date } | undefined): number | null {
  const ms = at?.toDate?.().getTime()
  return ms !== undefined && Number.isFinite(ms) ? ms : null
}

function mapStats(response: Awaited<ReturnType<typeof jobsClient.getStats>>): StatsSnapshot {
  const queues = response.queues.map(q => {
    const pending = Number(q.pending)
    const running = Number(q.running)
    const completed = Number(q.completed)
    const failed = Number(q.failed)
    const paused = Number(q.paused)
    const retrying = Number(q.retrying)
    const waiting = Number(q.waiting)
    const cancelled = Number(q.cancelled)
    return {
      name: q.name,
      pending,
      running,
      completed,
      failed,
      paused,
      retrying,
      waiting,
      cancelled,
      isPaused: q.isPaused,
      oldestPendingAt: timestampMs(q.oldestPendingAt),
      total: pending + running + completed + failed + paused + retrying + waiting + cancelled,
    }
  })
  let oldest: number | null = null
  for (const queue of queues) {
    // An intentionally paused queue is not a backlog anyone must act on.
    if (!queue.isPaused && queue.oldestPendingAt !== null && (oldest === null || queue.oldestPendingAt < oldest)) oldest = queue.oldestPendingAt
  }
  return {
    totalPending: Number(response.totalPending),
    totalRunning: Number(response.totalRunning),
    totalCompleted: Number(response.totalCompleted),
    totalFailed: Number(response.totalFailed),
    totalPaused: Number(response.totalPaused),
    totalRetrying: Number(response.totalRetrying),
    totalWaiting: Number(response.totalWaiting),
    totalCancelled: Number(response.totalCancelled),
    activeWorkers: Number(response.activeWorkers),
    oldestPendingAt: oldest,
    queues,
  }
}

/** Read the stats now (a reader asked: stale data's Reload). Quiet: the figures stay up while it runs. */
export function reload(): Promise<void> {
  return resource.refresh({ restart: true })
}

export function start() {
  consumers += 1
  if (consumers > 1) return
  resource.start()
  unbind = bindLive(resource, isJobOrQueueEvent, 500)
}

export function stop() {
  consumers = Math.max(0, consumers - 1)
  if (consumers > 0) return
  unbind?.()
  unbind = null
  resource.stop()
}
