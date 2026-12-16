// The Scheduled controller: the list, the URL, and the clock that keeps "in 4m59s" honest.
// Rules live in lib/scheduledModel.ts; the route only renders. Plain getters so tests can read it.

import { jobsClient } from '../../lib/client'
import {
  filterSchedules,
  newlyDue,
  nextSort,
  parseScheduledQuery,
  scheduledHash,
  sortSchedules,
  toScheduleRow,
  type HealthFilter,
  type ScheduleRow,
  type ScheduleSortKey,
  type ScheduledView,
} from '../../lib/scheduledModel'
import { POLL_INTERVAL_MS } from '../../lib/statusStrip'
import { createClock } from '../../lib/stores/clock.svelte'
import { bindLive, liveFrozen } from '../../lib/stores/liveEvents.svelte'
import { createDebounce, createResource } from '../../lib/stores/resource.svelte'

const TYPING_MS = 250
/** Every boundary the page has already refreshed for; pruned so a long-open tab does not grow it. */
const SEEN_CAP = 500

export function createScheduledPage(options: { now?: () => number } = {}) {
  const read = options.now ?? Date.now
  const clock = createClock(1000, read)
  let view = $state<ScheduledView>(parseScheduledQuery(window.location.hash))
  const seen = new Set<string>()

  const res = createResource<ScheduleRow[]>({
    fetcher: async (signal) => (await jobsClient.listScheduledJobs({}, { signal })).jobs.map(toScheduleRow),
    // Not routePollMs: nothing on the event stream announces a cron boundary or a schedule edit, so
    // next-run and last-run only stay true by polling. Keep it at 5s even while the stream is live.
    intervalMs: POLL_INTERVAL_MS,
    frozen: liveFrozen,
    now: read,
  })

  const all = () => res.data ?? []
  const shown = () => sortSchedules(filterSchedules(all(), view), view.sort, view.dir)

  // ---- URL ------------------------------------------------------------------

  function writeUrl() {
    const hash = scheduledHash(view)
    if (window.location.hash !== hash) window.history.replaceState(window.history.state, '', hash)
  }
  const typing = createDebounce(writeUrl, TYPING_MS)

  function setText(field: 'name' | 'queue', value: string) {
    view = { ...view, [field]: value }
    typing.call()
  }

  function setHealth(health: HealthFilter) {
    view = { ...view, health }
    typing.cancel()
    writeUrl()
  }

  function sortBy(column: ScheduleSortKey) {
    view = { ...view, ...nextSort(view, column) }
    typing.cancel()
    writeUrl()
  }

  function pickSort(sort: ScheduleSortKey, dir: 'asc' | 'desc') {
    view = { ...view, sort, dir }
    typing.cancel()
    writeUrl()
  }

  function clearFilters() {
    typing.cancel()
    view = { ...view, name: '', queue: '', health: '' }
    writeUrl()
  }

  function onHashChange() {
    const hash = window.location.hash
    if (!hash.startsWith('#/scheduled') || hash === scheduledHash(view)) return
    view = parseScheduledQuery(hash)
  }

  // ---- the countdown --------------------------------------------------------

  /**
   * Called on every clock tick. A boundary that has passed is "due now" on screen, and the server's
   * next run only moves on the next poll (5s). So the page asks once per passed boundary: "due now"
   * resolves within a request instead of waiting out the poll. While frozen it asks nothing (and
   * remembers nothing, so unfreezing still catches up).
   */
  function tickDue() {
    if (liveFrozen()) return
    const due = newlyDue(all(), clock.now, seen)
    if (due.length === 0) return
    if (seen.size > SEEN_CAP) seen.clear()
    for (const key of due) seen.add(key)
    void res.refresh()
  }

  function start(): () => void {
    res.start()
    clock.start()
    // No job-event binding: a busy queue would turn every job event into a refetch of this list.
    // The 5s poll keeps it true; a resume from paused still catches up.
    const unbind = bindLive(res, () => false)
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
    tickDue,
    /** Test hook: read the clock now, as its interval would. */
    tick: () => clock.tick(),
    setText,
    setHealth,
    sortBy,
    pickSort,
    clearFilters,
    reload: () => res.refresh({ restart: true, foreground: true }),
    get view() { return view },
    get all() { return all() },
    get shown() { return shown() },
    get loading() { return res.loading },
    get hasData() { return res.data !== undefined },
    get error() { return res.error },
    get lastUpdated() { return res.lastUpdated },
    get refreshFailed() { return res.data !== undefined && res.error !== null },
    get now() { return clock.now },
    get filtered() { return view.name !== '' || view.queue !== '' || view.health !== '' },
  }
}

export type ScheduledPage = ReturnType<typeof createScheduledPage>
