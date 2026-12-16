// The Workflows list controller: the page, the URL and the "open the failed job" lookup.
// Rules live in lib/workflowsModel.ts; the route and its card only render. Plain getters for tests.

import { jobsClient } from '../../lib/client'
import { stripCode } from '../../lib/loadError'
import { HOT_STATS_SETTLE_MS } from '../../lib/statusStrip'
import { bindLive, isJobEvent, liveFrozen, routePollMs } from '../../lib/stores/liveEvents.svelte'
import { createDebounce, createResource } from '../../lib/stores/resource.svelte'
import { toast } from '../../lib/stores/toast.svelte'
import { clampPage } from '../../lib/pagerModel'
import {
  arrangeWorkflows,
  failedTarget,
  PAGE_SIZE,
  pageCount,
  parseWorkflowsQuery,
  rangeOf,
  toWorkflowRow,
  workflowsHash,
  type WorkflowRow,
  type WorkflowSort,
  type WorkflowsView,
} from '../../lib/workflowsModel'

export interface WorkflowsData {
  rows: WorkflowRow[]
  total: number
}

const TYPING_MS = 250

export function createWorkflowsPage() {
  let view = $state<WorkflowsView>(parseWorkflowsQuery(window.location.hash))
  let opening = $state<Set<string>>(new Set())

  // The status and page are read when the request is made, so a restart asks the new question.
  const res = createResource<WorkflowsData>({
    fetcher: async (signal) => {
      const ask = () => jobsClient.listWorkflows({ page: view.page, limit: PAGE_SIZE, status: view.status }, { signal })
      let response = await ask()
      // The list shrank under the reader (or the link names a page that is gone): move to the last page that
      // exists, write the URL in place (a correction is not a history entry) and ask again.
      const last = pageCount(Number(response.total))
      if (!signal.aborted && view.page > last) {
        view = { ...view, page: last }
        write('replace')
        response = await ask()
      }
      return { rows: response.workflows.map(toWorkflowRow), total: Number(response.total) }
    },
    intervalMs: routePollMs,
    // The roll-up counters change as children finish: one settle after an event-driven refresh.
    settleAfterMs: HOT_STATS_SETTLE_MS,
    frozen: liveFrozen,
  })

  const total = () => res.data?.total ?? 0

  /** A page or status change supersedes any request in flight and shows skeletons. */
  function load() {
    return res.refresh({ restart: true, foreground: true })
  }

  // ---- URL ------------------------------------------------------------------

  function write(mode: 'push' | 'replace') {
    const hash = workflowsHash(view)
    if (window.location.hash === hash) return
    // replaceState does not fire hashchange; assigning the hash does, and onHashChange ignores a hash that is already the view.
    if (mode === 'replace') window.history.replaceState(window.history.state, '', hash)
    else window.location.hash = hash
  }

  const typing = createDebounce(() => write('replace'), TYPING_MS)

  /** Filtering is the server's: a new status starts again at page 1. */
  function setStatus(status: string) {
    if (status === view.status) return
    view = { ...view, status, page: 1 }
    write('push')
    void load()
  }

  /** Search and sort only reorder the page already loaded: no request. */
  function setQuery(q: string) {
    view = { ...view, q }
    typing.call()
  }

  function setSort(sort: WorkflowSort) {
    view = { ...view, sort }
    typing.cancel()
    write('replace')
  }

  function goToPage(next: number) {
    const bounded = clampPage(next, pageCount(total()))
    if (bounded === view.page) return
    view = { ...view, page: bounded }
    write('push')
    void load()
  }

  function clearFilters() {
    typing.cancel()
    view = { status: '', q: '', sort: 'failed', page: 1 }
    write('push')
    void load()
  }

  function onHashChange() {
    const hash = window.location.hash
    if (!hash.startsWith('#/workflows') || /^#\/workflows\/[^?]/.test(hash)) return
    if (hash === workflowsHash(view)) return
    const next = parseWorkflowsQuery(hash)
    const refetch = next.status !== view.status || next.page !== view.page
    view = next
    if (refetch) void load()
  }

  // ---- the failed job ---------------------------------------------------------

  /**
   * The list carries counts, not child ids, so "Open failed job" asks GetWorkflow for the tree and goes
   * to the first failed child (see failedTarget for the fallbacks).
   */
  async function openFailed(row: WorkflowRow) {
    if (opening.has(row.rootId)) return
    opening = new Set(opening).add(row.rootId)
    try {
      const response = await jobsClient.getWorkflow({ jobId: row.rootId })
      window.location.hash = failedTarget(row.rootId, row.rootStatus, response.children)
    } catch (e) {
      toast.push({ kind: 'err', msg: `Couldn't open the failed job: ${stripCode(e instanceof Error ? e.message : '') || 'request failed'}` })
    } finally {
      const next = new Set(opening)
      next.delete(row.rootId)
      opening = next
    }
  }

  function start(): () => void {
    res.start()
    const unbind = bindLive(res, isJobEvent)
    window.addEventListener('hashchange', onHashChange)
    return () => {
      unbind()
      typing.cancel()
      window.removeEventListener('hashchange', onHashChange)
      res.dispose()
    }
  }

  return {
    start,
    setStatus,
    setQuery,
    setSort,
    goToPage,
    clearFilters,
    openFailed,
    reload: load,
    onHashChange,
    isOpening: (id: string) => opening.has(id),
    get view() { return view },
    get rows() { return arrangeWorkflows(res.data?.rows ?? [], view) },
    get loadedCount() { return res.data?.rows.length ?? 0 },
    get total() { return total() },
    get totalPages() { return pageCount(total()) },
    get range() { return rangeOf(total(), view.page) },
    get loading() { return res.loading },
    get hasData() { return res.data !== undefined },
    get error() { return res.error },
    get lastUpdated() { return res.lastUpdated },
    get refreshFailed() { return res.data !== undefined && res.error !== null },
    get filtered() { return view.status !== '' || view.q !== '' || view.sort !== 'failed' },
  }
}

export type WorkflowsPage = ReturnType<typeof createWorkflowsPage>
