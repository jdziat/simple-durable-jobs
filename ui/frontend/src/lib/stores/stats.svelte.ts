import { jobsClient } from '../client'
import { POLL_INTERVAL_MS } from '../statusStrip'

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

export const stats = $state<{ value: StatsSnapshot | null }>({ value: null })
export const lastUpdated = $state<{ value: number }>({ value: 0 })
export const polling = $state<{ value: boolean }>({ value: false })
export const error = $state<{ value: string | null }>({ value: null })

let interval: ReturnType<typeof setInterval> | null = null
let consumers = 0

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

async function load() {
  if (polling.value) return
  polling.value = true
  try {
    stats.value = mapStats(await jobsClient.getStats({}))
    lastUpdated.value = Date.now()
    error.value = null
  } catch (e) {
    error.value = e instanceof Error ? e.message : 'Failed to load stats'
  } finally {
    polling.value = false
  }
}

export function start() {
  consumers += 1
  if (interval) return
  void load()
  interval = setInterval(() => void load(), POLL_INTERVAL_MS)
}

export function stop() {
  consumers = Math.max(0, consumers - 1)
  if (consumers > 0 || !interval) return
  clearInterval(interval)
  interval = null
}
