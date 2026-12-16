// The Queues controller: the list, the URL, and the four things a queue row can do (pause or resume,
// retry what failed, purge failed, purge completed). Rules live in lib/queuesModel.ts; the route and
// its parts only render. Plain getters (no $derived) so the unit tests can read it without a component.

import { jobsClient } from '../../lib/client'
import { skipReasonText } from '../../lib/jobsBulk'
import {
  defaultDir,
  filterQueues,
  LIST_PAGE,
  nextSort,
  pagesFor,
  parseQueuesQuery,
  planRetry,
  queuesHash,
  retryAllAvailability,
  retryFailureMessage,
  sortQueues,
  toQueueRow,
  totalsOf,
  type QueueRow,
  type QueueSortKey,
  type QueuesView,
  type RetryPlan,
} from '../../lib/queuesModel'
import { stripCode } from '../../lib/loadError'
import { HOT_STATS_SETTLE_MS } from '../../lib/statusStrip'
import { createClock } from '../../lib/stores/clock.svelte'
import { bindLive, isJobOrQueueEvent, liveFrozen, routePollMs } from '../../lib/stores/liveEvents.svelte'
import { createDebounce, createResource } from '../../lib/stores/resource.svelte'
import { toast } from '../../lib/stores/toast.svelte'

export type PurgeStatus = 'failed' | 'completed'

export type QueueConfirm =
  | { kind: 'purge'; queue: QueueRow; status: PurgeStatus; count: number }
  | { kind: 'retry'; queue: string; plan: RetryPlan }
  | null

const TYPING_MS = 250
const BULK_TIMEOUT_MS = 30_000

function message(e: unknown, fallback: string): string {
  return e instanceof Error && e.message ? stripCode(e.message) : fallback
}

export function createQueuesPage() {
  const clock = createClock(1000)
  let view = $state<QueuesView>(parseQueuesQuery(window.location.hash))
  let confirm = $state<QueueConfirm>(null)
  // Queue names with a pause/resume/retry-read in flight: one request per queue at a time.
  let busy = $state<Set<string>>(new Set())
  let confirmBusy = $state(false)

  const res = createResource<QueueRow[]>({
    fetcher: async (signal) => (await jobsClient.listQueues({}, { signal })).queues.map(toQueueRow),
    intervalMs: routePollMs,
    settleAfterMs: HOT_STATS_SETTLE_MS,
    frozen: liveFrozen,
  })

  const all = () => res.data ?? []
  const shown = () => sortQueues(filterQueues(all(), view.q), view.sort, view.dir, clock.now)

  // ---- URL ------------------------------------------------------------------

  // replaceState does not fire hashchange, so a filter that writes the URL never re-reads itself.
  function writeUrl() {
    const hash = queuesHash(view)
    if (window.location.hash !== hash) window.history.replaceState(window.history.state, '', hash)
  }
  const typing = createDebounce(writeUrl, TYPING_MS)

  function setQuery(q: string) {
    view = { ...view, q }
    typing.call()
  }

  /** A column header: the active column flips direction, a new one opens in its natural direction. */
  function sortBy(column: QueueSortKey) {
    view = { ...view, ...nextSort(view, column) }
    typing.cancel()
    writeUrl()
  }

  /** The sort Select (phones, where there are no headers): a key:dir pair, so a header-reversed sort stays selectable. */
  function pickSort(pair: string) {
    const [key, dir] = pair.split(':')
    const sort = key as QueueSortKey
    view = { ...view, sort, dir: dir === 'asc' || dir === 'desc' ? dir : defaultDir(sort) }
    typing.cancel()
    writeUrl()
  }

  function clearFilter() {
    typing.cancel()
    view = { ...view, q: '' }
    writeUrl()
  }

  /** Back/forward and nav links change the hash without a new component: read it again. */
  function onHashChange() {
    const hash = window.location.hash
    if (!hash.startsWith('#/queues')) return
    if (hash === queuesHash(view)) return
    view = parseQueuesQuery(hash)
  }

  // ---- actions --------------------------------------------------------------

  function mark(name: string, on: boolean) {
    const next = new Set(busy)
    if (on) next.add(name)
    else next.delete(name)
    busy = next
  }

  function reload() {
    // settle: ListQueues is served from the server's 2s stats cache, so a read right after a
    // pause, resume, retry or purge can still show the old state.
    return res.refresh({ restart: true, settle: true })
  }

  async function setPaused(name: string, paused: boolean) {
    if (busy.has(name)) return
    mark(name, true)
    try {
      if (paused) await jobsClient.pauseQueue({ name })
      else await jobsClient.resumeQueue({ name })
      toast.push({ kind: 'ok', msg: `queue "${name}" ${paused ? 'paused' : 'resumed'}` })
      await reload()
    } catch (e) {
      toast.push({ kind: 'err', msg: `Couldn't ${paused ? 'pause' : 'resume'} queue "${name}": ${message(e, 'request failed')}` })
    } finally {
      mark(name, false)
    }
  }

  function openPurge(queue: QueueRow, status: PurgeStatus) {
    confirm = { kind: 'purge', queue, status, count: status === 'failed' ? queue.failed : queue.completed }
  }

  /**
   * Retry every failed job on a queue. The ids are read first (ListJobs, newest page first, 100 a
   * call, capped at one bulk call's worth) so the confirm can NAME what it will touch; nothing is
   * sent until the reader types REQUEUE.
   */
  async function startRetry(queue: QueueRow) {
    if (busy.has(queue.name) || confirm) return
    const availability = retryAllAvailability(queue.failed)
    if (!availability.ok) {
      toast.push({ kind: 'err', msg: availability.reason })
      return
    }
    mark(queue.name, true)
    try {
      const jobs: { id: string; deadLetteredAt: unknown }[] = []
      const pages = pagesFor(queue.failed)
      for (let page = 1; page <= pages; page++) {
        const response = await jobsClient.listJobs({ status: 'failed', queue: queue.name, page, limit: LIST_PAGE })
        for (const j of response.jobs) jobs.push({ id: j.id, deadLetteredAt: j.deadLetteredAt })
        if (response.jobs.length < LIST_PAGE) break
      }
      const plan = planRetry(jobs)
      if (plan.ids.length === 0) {
        toast.push({ kind: 'ok', msg: `Nothing to retry on queue "${queue.name}"` })
        void reload()
        return
      }
      confirm = { kind: 'retry', queue: queue.name, plan }
    } catch (e) {
      toast.push({ kind: 'err', msg: `Couldn't read the failed jobs of "${queue.name}": ${message(e, 'request failed')}` })
    } finally {
      mark(queue.name, false)
    }
  }

  function cancelConfirm() {
    if (confirmBusy) return
    confirm = null
  }

  async function confirmNow() {
    const c = confirm
    if (!c || confirmBusy) return
    confirmBusy = true
    try {
      if (c.kind === 'purge') {
        const response = await jobsClient.purgeQueue({ name: c.queue.name, status: c.status })
        toast.push({ kind: 'ok', msg: `deleted ${Number(response.deleted ?? 0)} ${c.status} jobs` })
      } else {
        const ids = c.plan.ids
        const response = await jobsClient.bulkRetryJobs({ ids }, { signal: AbortSignal.timeout(BULK_TIMEOUT_MS) })
        const skipped = response.skipped.length
        const first = response.skipped[0]
        toast.push({
          kind: skipped > 0 ? 'err' : 'ok',
          msg:
            `Retried ${response.count} of ${ids.length} failed ${ids.length === 1 ? 'job' : 'jobs'} on "${c.queue}"` +
            (first ? `. ${skipped} skipped: ${skipReasonText(first.reason, 'retry')}` : ''),
        })
      }
      confirm = null
    } catch (e) {
      // A retry that did not finish cleanly may still have retried some of its jobs (the server loops over
      // the ids one by one), so say so; the list is re-read either way (finally), not left showing old counts.
      const msg = c.kind === 'purge' ? message(e, 'Failed to purge queue') : retryFailureMessage(c.queue, c.plan.ids.length, message(e, ''), BULK_TIMEOUT_MS / 1000)
      toast.push({ kind: 'err', msg })
      confirm = null
    } finally {
      confirmBusy = false
      void reload()
    }
  }

  // ---- lifecycle ------------------------------------------------------------

  function start(): () => void {
    res.start()
    clock.start()
    const unbind = bindLive(res, isJobOrQueueEvent)
    window.addEventListener('hashchange', onHashChange)
    return () => {
      unbind()
      typing.cancel()
      clock.stop()
      window.removeEventListener('hashchange', onHashChange)
      res.dispose()
    }
  }

  return {
    start,
    reload: () => res.refresh({ restart: true, foreground: true }),
    setQuery,
    sortBy,
    pickSort,
    clearFilter,
    setPaused,
    openPurge,
    startRetry,
    cancelConfirm,
    confirmNow,
    /** Test hook: fire the hashchange the browser would. */
    onHashChange,
    get view() { return view },
    get all() { return all() },
    get shown() { return shown() },
    get totals() { return totalsOf(all()) },
    get loading() { return res.loading },
    get hasData() { return res.data !== undefined },
    get error() { return res.error },
    get lastUpdated() { return res.lastUpdated },
    /** The last refresh failed while rows are on screen: what is shown is the last good read. */
    get refreshFailed() { return res.data !== undefined && res.error !== null },
    get confirm() { return confirm },
    get confirmBusy() { return confirmBusy },
    isBusy: (name: string) => busy.has(name),
    get now() { return clock.now },
  }
}

export type QueuesPage = ReturnType<typeof createQueuesPage>
