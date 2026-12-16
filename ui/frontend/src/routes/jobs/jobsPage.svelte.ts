// State and actions for the Jobs route. The route file only renders; every
// decision lives here or in the pure modules it calls (jobsQuery, jobsRows,
// jobsSelection, savedViews).
//
// Filter state lives in the URL hash. Two write modes:
//   push     discrete choices (status, range, chip removal, sort, page, view):
//            a new history entry, so Back undoes them.
//   replace  typing: the same entry is rewritten (history.replaceState) after
//            the debounce, so one search does not leave 12 Back steps.
// A hashchange (Back/Forward, a link, an edited URL) is parsed and applied only
// when it differs from the state already held, so our own writes never loop.

import { Timestamp } from '@bufbuild/protobuf'
import { onMount } from 'svelte'
import { jobsClient } from '../../lib/client'
import { bindLive, liveEvents, liveFrozen, routePollMs } from '../../lib/stores/liveEvents.svelte'
import { jobEventMatchesQueue } from '../../lib/stores/liveConnection.svelte'
import { createResetDebounce, createResource } from '../../lib/stores/resource.svelte'
import { toast } from '../../lib/stores/toast.svelte'
import { stats } from '../../lib/stores/stats.svelte'
import {
  BUILTIN_VIEWS,
  loadViews,
  removeView,
  saveView,
  type JobsView,
} from '../../lib/savedViews'
import {
  emptyFilter,
  jobsHash,
  parseJobsQuery,
  sameFilter,
  serializeJobsQuery,
  toListQuery,
  PAGE_LIMIT,
  type JobsFilter,
  type JobsSortKey,
} from '../../lib/jobsQuery'
import { clampPage, pageCount, rangeOf } from '../../lib/pagerModel'
import { displayStatus, mapJob, type JobItem, type RowAction } from '../../lib/jobsRows'
import {
  describeScope,
  describeWhere,
  isDeadLettered,
  describeActive,
  isActiveStatus,
  isRetryable,
  retryDisabledReason,
  skipReasonText,
  typeCountOf,
  type BulkItem,
} from '../../lib/jobsBulk'
import { applyRange, pageSelection, pruneSelection, rangeIds, toggleId } from '../../lib/jobsSelection'

/** Upper bound for one bulk call; the server answers in well under this. */
export const BULK_TIMEOUT_MS = 60_000

export type SingleConfirm = { kind: 'cancel' | 'delete' | 'requeue'; id: string }
/**
 * `ids` are what the action will touch by default. A bulk delete moves running, waiting,
 * retrying and paused jobs to `activeIds` (and says so); the reader must opt in to include them.
 */
export type BulkConfirm = {
  kind: 'bulk-delete' | 'bulk-retry'
  ids: string[]
  activeIds: string[]
  activeSummary: string
  frozenAt: number
}
export type ConfirmState = SingleConfirm | BulkConfirm | null

export interface BulkSkipped {
  id: string
  type: string
  /** Plain-language reason. */
  reason: string
  /** What the server said, kept for the title attribute. */
  raw: string
  /** Display status when we knew it. */
  status: string
}
export interface BulkResult {
  action: 'retry' | 'delete'
  /** "Delete 6 selected jobs": what was asked, so a result is never mistaken for the filter. */
  label: string
  count: number
  skipped: BulkSkipped[]
}

type JobsPage = { jobs: JobItem[]; total: number }

/** The most ids one bulk RPC accepts (ui/service.go maxBulkJobIDs). */
export const MAX_BULK = 1000
const TYPING_DEBOUNCE_MS = 250

export function createJobsPage(navigate: (path: string) => void) {
  let filter = $state<JobsFilter>(parseJobsQuery(window.location.hash))
  let selected = $state<ReadonlySet<string>>(new Set())
  // True when the selection came from "select all N matching" and so may include ids not on this page.
  let allMatching = $state(false)
  let anchor: string | null = null
  let confirm = $state<ConfirmState>(null)
  let bulkBusy = $state(false)
  let bulkResult = $state<BulkResult | null>(null)
  let views = $state<JobsView[]>(loadViews())
  let transitionIds = $state<ReadonlySet<string>>(new Set())
  let selectionNote = $state('')
  // Bumped whenever the selection stops being the reader's current one (filter, sort, page, hash,
  // clear). An async step that captured an older value must drop its result.
  let epoch = 0
  let walking = $state(false)
  let allMatchingAt = $state(0)
  let allMatchingTotal = $state(0)
  let allMatchingStale = $state(false)
  // A bulk call's own epoch lets the page tell "the list changed while it was in flight".
  let defaultNote = $state<'' | 'attention' | 'all'>('')
  const previousStatuses = new Map<string, string>()
  const infoById = new Map<string, BulkItem>()
  let transitionTimer: ReturnType<typeof setTimeout> | null = null

  // The fetcher reads `filter` when the request is made, so a restart always
  // asks the current question; polls and live events refresh in place.
  const res = createResource<JobsPage>({
    fetcher: async (signal) => {
      const ask = async () => {
        const q = toListQuery(filter, Date.now())
        const response = await jobsClient.listJobs(
          {
            status: q.status,
            queue: q.queue,
            type: q.type,
            search: q.search,
            tenant: q.tenant,
            since: q.since ? Timestamp.fromDate(q.since) : undefined,
            until: q.until ? Timestamp.fromDate(q.until) : undefined,
            metaContains: q.metaContains,
            page: q.page,
            limit: q.limit,
            sortKey: q.sortKey,
            sortDir: q.sortDir,
          },
          { signal },
        )
        return { jobs: response.jobs.map(mapJob), total: Number(response.total) }
      }
      let answer = await ask()
      // The list shrank under the reader (or the link names a page that is gone): the page asked for is past
      // the last one. Move to the last page that exists, write the URL in place (a correction is not a new
      // history entry), drop the selection like any page change, and ask again, so the empty page is never shown.
      if (!signal.aborted && filter.page > pageCount(answer.total, PAGE_LIMIT)) {
        filter = { ...filter, page: pageCount(answer.total, PAGE_LIMIT) }
        clearSelection('Selection cleared because the list changed.')
        writeUrl('replace')
        answer = await ask()
      }
      return answer
    },
    intervalMs: routePollMs,
    frozen: liveFrozen,
  })

  // Plain reads of the resource, not $derived: the template tracks them through the getters below,
  // and the controller's own logic (and its unit tests) always sees the current value.
  const jobs = () => res.data?.jobs ?? []
  const total = () => res.data?.total ?? 0
  const pageIds = () => jobs().map((j) => j.id)
  const rangeStart = () => rangeOf(total(), filter.page, PAGE_LIMIT).start
  const rangeEnd = () => rangeOf(total(), filter.page, PAGE_LIMIT).end
  const totalPages = () => pageCount(total(), PAGE_LIMIT)
  const pageState = () => pageSelection(selected, pageIds())

  function reload() {
    return res.refresh({ restart: true, foreground: true })
  }

  // ---- URL <-> filter ------------------------------------------------------

  function writeUrl(mode: 'push' | 'replace') {
    const hash = jobsHash(filter)
    if (window.location.hash === hash) return
    if (mode === 'replace') {
      // replaceState does not fire hashchange, so nothing else reacts to this write.
      window.history.replaceState(window.history.state, '', hash)
    } else {
      window.location.hash = hash
    }
  }

  const typingDebounce = createResetDebounce(() => {
    writeUrl('replace')
    void reload()
  }, TYPING_DEBOUNCE_MS)

  function clearSelection(note = '') {
    epoch++
    if (selected.size > 0 || allMatching) selectionNote = note
    selected = new Set()
    allMatching = false
    allMatchingStale = false
    anchor = null
  }

  /**
   * Change the filter. Any change to what the list shows (including sort and
   * page) drops the selection: selected ids belong to the old result set, and
   * acting on rows the reader can no longer see is how a bulk delete goes wrong.
   * There is no undo; the bar says so in the live region.
   */
  function update(patch: Partial<JobsFilter>, mode: 'push' | 'typing', resetPage = true) {
    const next: JobsFilter = { ...filter, ...patch }
    if (resetPage && patch.page === undefined) next.page = 1
    // Dropping the status filter returns to the all-jobs default sort.
    if ('status' in patch && patch.status !== filter.status && !('sort' in patch)) {
      next.sort = ''
      next.dir = 'desc'
    }
    // Choosing "All statuses" on purpose must survive a reload: a bare #/jobs would reopen on Needs attention.
    if ('status' in patch && patch.status === '' && patch.all === undefined) next.all = true
    if (serializeJobsQuery(next) === serializeJobsQuery(filter)) {
      filter = next
      return
    }
    filter = next
    defaultNote = ''
    interacted = true
    clearSelection('Selection cleared because the list changed.')
    // A confirm names the selection it was opened for; a changed list makes it a lie.
    confirm = null
    bulkResult = null
    if (mode === 'typing') {
      typingDebounce.call(false)
    } else {
      typingDebounce.cancel()
      writeUrl('push')
      void reload()
    }
  }

  /**
   * The ONE rule for a bare #/jobs (first load, the nav link, a pasted bare URL): triage-first.
   * Needs attention while anything has failed, otherwise all jobs on purpose (all=1). Null until
   * the first stats answer. A link with any query is a request and is never rewritten.
   */
  function triage(): { filter: JobsFilter; note: 'attention' | 'all' } | null {
    const snapshot = stats.value
    if (!snapshot) return null
    return snapshot.totalFailed > 0
      ? { filter: { ...emptyFilter(), status: 'attention' }, note: 'attention' }
      : { filter: { ...emptyFilter(), all: true }, note: 'all' }
  }

  function applyHash() {
    if (!window.location.hash.startsWith('#/jobs')) return
    if (window.location.hash.split('?')[0] !== '#/jobs') return
    typingDebounce.cancel()
    let next = parseJobsQuery(window.location.hash)
    const bare = !window.location.hash.includes('?') || serializeJobsQuery(next) === ''
    const t = bare ? triage() : null
    if (t) {
      next = t.filter
      defaultNote = t.note
      filter = next
      writeUrl('replace')
      pendingTriage = false
    } else {
      defaultNote = ''
      // Bare, but no stats yet: show it as-is and apply the default when they arrive (if untouched).
      pendingTriage = bare
      interacted = false
      if (sameFilter(next, filter) && next.page === filter.page) return
      filter = next
    }
    clearSelection('Selection cleared because the list changed.')
    confirm = null
    bulkResult = null
    void reload()
  }

  function clearFilters() {
    // all=1: Clear shows every job on purpose, and a reload or a shared link must show the same.
    update({ ...emptyFilter(), all: true }, 'push')
  }

  function dismissDefaultNote() {
    defaultNote = ''
  }

  function sortBy(key: JobsSortKey) {
    const dir = filter.sort === key ? (filter.dir === 'asc' ? 'desc' : 'asc') : key === 'createdAt' ? 'desc' : 'asc'
    update({ sort: key, dir }, 'push')
  }

  function goToPage(page: number) {
    const clamped = clampPage(page, totalPages())
    if (clamped === filter.page) return
    update({ page: clamped }, 'push', false)
  }

  // ---- saved views ---------------------------------------------------------

  function applyView(view: JobsView) {
    update({ ...emptyFilter(), ...parseJobsQuery(view.query), page: 1 }, 'push')
  }

  function saveCurrentView(name: string): boolean {
    const query = serializeJobsQuery(filter, { page: false })
    const out = saveView(views, name, query)
    views = out.views
    if (!out.stored) toast.push({ kind: 'info', msg: 'Saved for this session only: browser storage is unavailable' })
    return out.views.length > 0
  }

  function deleteView(id: string) {
    views = removeView(views, id)
  }

  // ---- selection -----------------------------------------------------------

  function toggleRow(id: string, shift = false) {
    selectionNote = ''
    const turningOn = !selected.has(id)
    if (shift && anchor && anchor !== id) {
      selected = applyRange(selected, rangeIds(pageIds(), anchor, id), turningOn)
    } else {
      selected = toggleId(selected, id)
    }
    anchor = id
    allMatching = false
  }

  function togglePage() {
    selectionNote = ''
    allMatching = false
    selected = pageState() === 'all' ? applyRange(selected, pageIds(), false) : applyRange(selected, pageIds(), true)
  }

  /**
   * "Select all N matching": walks the pages (100 per call) of ONE snapshot of the
   * filter and the clock, so a filter change mid-walk cannot mix two result sets.
   * If the selection was cleared or the filter changed while it ran (epoch moved),
   * the answer is dropped, not applied. Offered only when N fits one bulk call.
   */
  async function selectAllMatching() {
    if (walking || total() > MAX_BULK || total() <= jobs().length) return
    const mine = epoch
    const snapshot: JobsFilter = { ...filter, meta: [...filter.meta] }
    const at = Date.now()
    const expected = total()
    walking = true
    const ids = new Set<string>()
    const found: BulkItem[] = []
    try {
      for (let page = 1; ids.size < expected && page <= 20; page++) {
        const q = toListQuery({ ...snapshot, page }, at)
        const response = await jobsClient.listJobs({
          status: q.status,
          queue: q.queue,
          type: q.type,
          search: q.search,
          tenant: q.tenant,
          since: q.since ? Timestamp.fromDate(q.since) : undefined,
          until: q.until ? Timestamp.fromDate(q.until) : undefined,
          metaContains: q.metaContains,
          page,
          limit: 100,
          sortKey: q.sortKey,
          sortDir: q.sortDir,
        })
        if (mine !== epoch) return
        for (const j of response.jobs) {
          const item = mapJob(j)
          ids.add(item.id)
          found.push({ id: item.id, type: item.type, queue: item.queue, status: displayStatus(item) })
        }
        if (response.jobs.length === 0) break
      }
    } catch (e) {
      if (mine === epoch) toast.push({ kind: 'err', msg: e instanceof Error ? e.message : 'Could not select all matching jobs' })
      return
    } finally {
      walking = false
    }
    if (mine !== epoch) return
    for (const item of found) infoById.set(item.id, item)
    selected = ids
    allMatching = true
    allMatchingAt = at
    allMatchingTotal = ids.size
    allMatchingStale = false
    selectionNote = ''
  }

  function dismissSelection() {
    clearSelection()
  }

  // ---- row and bulk actions ------------------------------------------------

  async function run(label: string, call: () => Promise<unknown>, ok: string) {
    try {
      await call()
      toast.push({ kind: 'ok', msg: ok })
      void reload()
    } catch (e) {
      toast.push({ kind: 'err', msg: e instanceof Error ? e.message : `Failed to ${label}` })
    }
  }

  function act(action: RowAction, job: JobItem) {
    if (action === 'requeue' || action === 'cancel' || action === 'delete') {
      confirm = { kind: action, id: job.id }
      return
    }
    if (action === 'retry') return void run('retry job', () => jobsClient.retryJob({ id: job.id }), 'job queued for retry')
    if (action === 'pause') return void run('pause job', () => jobsClient.pauseJob({ id: job.id }), 'job paused')
    if (action === 'resume') return void run('resume job', () => jobsClient.resumeJob({ id: job.id }), 'job resumed')
  }

  function confirmSingle() {
    const c = confirm
    if (!c || (c.kind !== 'cancel' && c.kind !== 'delete' && c.kind !== 'requeue')) return
    confirm = null
    if (c.kind === 'cancel') void run('cancel job', () => jobsClient.cancelJob({ id: c.id }), 'job cancellation requested')
    if (c.kind === 'delete') void run('delete job', () => jobsClient.deleteJob({ id: c.id }), 'job deleted')
    if (c.kind === 'requeue') void run('requeue job', () => jobsClient.retryJob({ id: c.id }), 'job requeued')
  }

  function selectedItems(): BulkItem[] {
    const out: BulkItem[] = []
    for (const id of selected) {
      const info = infoById.get(id)
      if (info) out.push(info)
    }
    return out
  }

  /**
   * Starts a bulk action: delete always confirms (typed count); retry confirms when it
   * would replay dead-lettered jobs. A cross-page selection cannot be inspected row by
   * row, so under a failed-type filter it always confirms.
   */
  function startBulk(kind: 'retry' | 'delete') {
    const ids = [...selected]
    if (ids.length === 0 || ids.length > MAX_BULK || walking || allMatchingStale) return
    const frozenAt = liveEvents.paused ? liveEvents.pausedAt : 0
    const crossPageFailed = allMatching && (filter.status === 'failed' || filter.status === 'attention' || filter.status === 'dead-lettered')
    const hasDead = selectedItems().some(isDeadLettered) || filter.status === 'dead-lettered' || crossPageFailed
    if (kind === 'delete') {
      // The server deletes by id whatever the status. Jobs a worker may be running are held back
      // unless the reader opts in inside the confirm.
      const split = splitActive(ids)
      confirm = { kind: 'bulk-delete', ids: split.safe, activeIds: split.active, activeSummary: split.summary, frozenAt }
    } else if (hasDead) {
      confirm = { kind: 'bulk-retry', ids, activeIds: [], activeSummary: '', frozenAt }
    } else {
      void runBulk('retry', ids)
    }
  }

  /**
   * Splits ids into deletable and held-back, from the rows as they are NOW. A job whose state we
   * do not hold is treated as active: we cannot say a worker is not running it.
   */
  function splitActive(ids: string[]): { safe: string[]; active: string[]; summary: string } {
    const safe: string[] = []
    const active: string[] = []
    const held: BulkItem[] = []
    for (const id of ids) {
      const info = infoById.get(id)
      if (info && !isActiveStatus(info.status)) safe.push(id)
      else {
        active.push(id)
        held.push(info ?? { id, type: '', queue: '', status: 'unknown state' })
      }
    }
    return { safe, active, summary: describeActive(held) }
  }

  /** Scope of a set of ids for the confirm: counts by status, queues, a few types. */
  function scopeOf(ids: string[]) {
    const items = ids.map((id) => infoById.get(id)).filter((i): i is BulkItem => !!i)
    const scope = describeScope(items, ids.length)
    return { scope, where: describeWhere(scope, typeCountOf(items)), queues: scope.queues, types: scope.sampleTypes, typeCount: typeCountOf(items) }
  }

  /** Confirm stays open (and its button disabled, see `bulkBusy`) until the call lands. */
  function confirmBulk(includeActive = false) {
    const c = confirm
    if (!c || (c.kind !== 'bulk-delete' && c.kind !== 'bulk-retry') || bulkBusy) return
    // Job states are re-read here, not taken from when the dialog opened: a pending job may have
    // started running since. The server deletes by id and will not re-check.
    let ids = c.ids
    if (c.kind === 'bulk-delete') {
      const all = [...c.ids, ...c.activeIds]
      ids = includeActive ? all : splitActive(all).safe
    }
    if (ids.length === 0) return
    void runBulk(c.kind === 'bulk-delete' ? 'delete' : 'retry', ids)
  }

  async function runBulk(action: 'retry' | 'delete', ids: string[]) {
    if (bulkBusy) return
    bulkBusy = true
    const details = new Map<string, BulkItem>(infoById)
    for (const j of jobs()) details.set(j.id, { id: j.id, type: j.type, queue: j.queue, status: displayStatus(j) })
    try {
      // A hung request must not trap the page behind a busy confirm: abort after BULK_TIMEOUT_MS.
      const signal = AbortSignal.timeout(BULK_TIMEOUT_MS)
      const response =
        action === 'retry' ? await jobsClient.bulkRetryJobs({ ids }, { signal }) : await jobsClient.bulkDeleteJobs({ ids }, { signal })
      const skipped = response.skipped.map((s) => {
        const item = details.get(s.id)
        return {
          id: s.id,
          type: item?.type ?? '',
          reason: skipReasonText(s.reason, action, item?.status),
          raw: s.reason,
          status: item?.status ?? '',
        }
      })
      bulkResult = {
        action,
        label: `${action === 'delete' ? 'Delete' : 'Retry'} ${ids.length} selected ${ids.length === 1 ? 'job' : 'jobs'}`,
        count: response.count,
        skipped,
      }
      // The action is done: the selection is spent, always. Skipped jobs are listed with their
      // reasons in the result; leaving them selected would invite re-running the same refused action.
      clearSelection()
      selectionNote = ''
      void reload()
    } catch (e) {
      toast.push({ kind: 'err', msg: e instanceof Error ? e.message : `Bulk ${action} failed` })
    } finally {
      bulkBusy = false
      // The confirm that started this call closes when it ends, not when it starts.
      confirm = null
    }
  }

  /** Retry the skipped jobs whose status allows it (a server hiccup, not a wrong-status skip). */
  function retrySkipped() {
    const r = bulkResult
    if (!r) return
    const ids = r.skipped.filter((s) => isRetryable({ status: s.status })).map((s) => s.id)
    if (ids.length > 0) void runBulk('retry', ids)
  }

  // ---- data bookkeeping ----------------------------------------------------

  function noteTransitions(next: JobItem[]) {
    const changed = new Set<string>()
    for (const job of next) {
      const status = displayStatus(job)
      const previous = previousStatuses.get(job.id)
      if (previous && previous !== status) changed.add(job.id)
      previousStatuses.set(job.id, status)
      infoById.set(job.id, { id: job.id, type: job.type, queue: job.queue, status })
    }
    transitionIds = changed
    if (changed.size > 0) {
      if (transitionTimer) clearTimeout(transitionTimer)
      transitionTimer = setTimeout(() => {
        transitionIds = new Set()
        transitionTimer = null
      }, 420)
    }
  }

  /** Reacts to a page of data that actually landed (not a dropped stale response). */
  function landData(data: JobsPage) {
    noteTransitions(data.jobs)
    // "Select all N matching" holds ids from other pages that this page cannot check one by one.
    // What it can check: the total, and whether a row on screen is missing from the selection.
    // Either one means the set moved since it was taken, so the selection is stale and
    // bulk actions wait for a re-select.
    if (allMatching) {
      if (data.total !== allMatchingTotal || data.jobs.some((j) => !selected.has(j.id))) allMatchingStale = true
    } else {
      selected = pruneSelection(selected, data.jobs.map((j) => j.id))
    }
  }

  // ---- startup default ------------------------------------------------------

  // A bare #/jobs is triage-first: Needs attention when something has failed, everything
  // otherwise. At mount it waits for the first stats answer (or 1.2s) so the first request is the
  // right one; defaultNote says which applied. A link with any query (including all=1) is never rewritten.
  let decided = true
  let decideTimer: ReturnType<typeof setTimeout> | null = null
  // A bare hash that arrived (the nav link) before any stats did: apply the default once when
  // they land, unless the reader has touched the filters since.
  let pendingTriage = false
  let interacted = false

  function decide() {
    if (decided) return
    decided = true
    if (decideTimer) clearTimeout(decideTimer)
    const t = triage()
    if (t) {
      filter = t.filter
      defaultNote = t.note
      writeUrl('replace')
    }
    res.start()
  }

  /** Called once on mount: starts the resource now, or after the triage decision for a bare URL. */
  function begin() {
    const bare = serializeJobsQuery(filter) === '' && !window.location.hash.includes('?')
    decided = !bare
    if (decided) res.start()
    else if (stats.value) decide()
    else decideTimer = setTimeout(decide, 1200)
  }

  /** Called whenever the stats store changes. */
  function onStats() {
    if (!stats.value) return
    if (!decided) return decide()
    const bareNow = !window.location.hash.includes('?') && window.location.hash.split('?')[0] === '#/jobs'
    if (pendingTriage && !interacted && bareNow) {
      pendingTriage = false
      applyHash()
    }
  }

  function dispose() {
    if (decideTimer) clearTimeout(decideTimer)
    typingDebounce.cancel()
    res.dispose()
    if (transitionTimer) clearTimeout(transitionTimer)
  }

  /** Wire effects and the lifecycle. Call once from the route's script. */
  function mount() {
    // Row-flash bookkeeping and selection pruning follow the data that actually landed.
    $effect(() => {
      const data = res.data
      if (data) landData(data)
    })
    // No error toast: a failed list shows its message once, in the page (panel or banner).
    $effect(() => {
      void stats.value
      onStats()
    })

    onMount(() => {
      begin()
      window.addEventListener('hashchange', applyHash)
      // The predicate runs per event and reads the filter as it is NOW.
      const unbind = bindLive(res, (event) => jobEventMatchesQueue(event, () => filter.queue))
      return () => {
        window.removeEventListener('hashchange', applyHash)
        unbind()
        // A leaked debounce firing after a route change would write the URL: a global side effect.
        dispose()
      }
    })
  }

  return {
    mount,
    begin,
    onStats,
    decide,
    dispose,
    landData,
    get filter() { return filter },
    get jobs() { return jobs() },
    get total() { return total() },
    get loading() { return res.loading },
    get error() { return res.error },
    get hasData() { return res.data !== undefined },
    get rangeStart() { return rangeStart() },
    get rangeEnd() { return rangeEnd() },
    get totalPages() { return totalPages() },
    get selected() { return selected },
    get allMatching() { return allMatching },
    get pageState() { return pageState() },
    get selectionNote() { return selectionNote },
    get canSelectAllMatching() { return total() > jobs().length && total() <= MAX_BULK && pageState() === 'all' && !allMatching && !walking },
    get walking() { return walking },
    get allMatchingAt() { return allMatchingAt },
    get allMatchingStale() { return allMatchingStale },
    get scope() { return describeScope(selectedItems(), selected.size) },
    get where() { const items = selectedItems(); return describeWhere(describeScope(items, selected.size), typeCountOf(items)) },
    get onPageCount() { let n = 0; for (const id of pageIds()) if (selected.has(id)) n++; return n },
    get retryReason() { return retryDisabledReason(selectedItems(), selected.size) },
    get skippedRetryable() { return bulkResult ? bulkResult.skipped.filter((s) => isRetryable({ status: s.status })).length : 0 },
    get skippedInWorkflow() { return bulkResult ? bulkResult.skipped.some((s) => /^(Part of a workflow|A workflow parent)/.test(s.reason)) : false },
    get retryableCount() { return selectedItems().filter(isRetryable).length },
    get defaultNote() { return defaultNote },
    get tooManyToSelectAll() { return total() > MAX_BULK },
    get confirm() { return confirm },
    get bulkBusy() { return bulkBusy },
    get bulkResult() { return bulkResult },
    get views() { return views },
    builtinViews: BUILTIN_VIEWS,
    get transitionIds() { return transitionIds },
    update,
    clearFilters,
    dismissDefaultNote,
    applyHash,
    scopeOf,
    retrySkipped,
    sortBy,
    goToPage,
    reload,
    applyView,
    saveCurrentView,
    deleteView,
    toggleRow,
    togglePage,
    selectAllMatching,
    dismissSelection,
    act,
    openJob: (job: JobItem) => navigate(`#/jobs/${job.id}`),
    cancelConfirm: () => { confirm = null },
    confirmSingle,
    startBulk,
    confirmBulk,
    dismissBulkResult: () => { bulkResult = null },
  }
}

export type JobsPageController = ReturnType<typeof createJobsPage>
