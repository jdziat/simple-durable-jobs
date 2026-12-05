<script lang="ts">
  import PageHeader from '../lib/components/PageHeader.svelte'
  import { onMount } from 'svelte'
  import { jobsClient } from '../lib/client'
  import Button from '../lib/components/Button.svelte'
  import EmptyState from '../lib/components/EmptyState.svelte'
  import Input from '../lib/components/Input.svelte'
  import RelativeTime from '../lib/components/RelativeTime.svelte'
  import Select from '../lib/components/Select.svelte'
  import StatusBadge from '../lib/components/StatusBadge.svelte'
  import { createResetDebounce, createResource } from '../lib/stores/resource.svelte'
  import { bindLive, isJobEvent, liveFrozen, routePollMs } from '../lib/stores/liveEvents.svelte'
  import { workflowHref } from './job/jobModel'
  import { progressPct, progressWords, segmentPct, segmentsOf, type Segments } from '../lib/workflowProgress'

  type WorkflowItem = {
    rootJobId: string
    rootJobType: string
    rootJobStatus: string
    totalJobs: number
    completedJobs: number
    failedJobs: number
    runningJobs: number
    segmentRunningJobs: number
    pendingJobs: number
    seg: Segments
    strategy: string
    createdAt: Date | null
  }

  type SortKey = 'age' | 'failures' | 'progress'

  const limit = 20
  const statusOptions = [
    ['running', 'Running'],
    ['pending', 'Pending'],
    ['completed', 'Completed'],
    ['failed', 'Failed'],
    ['cancelled', 'Cancelled'],
    ['paused', 'Paused'],
    ['waiting', 'Waiting'],
  ] as const
  const statusSelectOptions = [
    { value: '', label: 'All Statuses' },
    ...statusOptions.map(([value, label]) => ({ value, label })),
  ]
  const sortOptions = [
    { value: 'age', label: 'Newest first' },
    { value: 'failures', label: 'Most failures' },
    { value: 'progress', label: 'Most progress' },
  ]

  let page = $state(1)
  let searchQuery = $state('')
  let statusFilter = $state('')
  let sortKey = $state<SortKey>('age')

  type WorkflowPage = { items: WorkflowItem[]; total: number }

  // page, limit and statusFilter are read when the request is made.
  const workflowsRes = createResource<WorkflowPage>({
    fetcher: async (signal) => {
      const response = await jobsClient.listWorkflows({ page, limit, status: statusFilter }, { signal })
      const items = response.workflows.map(wf => {
        // Clamped in one place (workflowProgress.ts) so the segments can never overflow the track.
        const seg = segmentsOf({ total: wf.totalJobs, completed: wf.completedJobs, failed: wf.failedJobs, running: wf.runningJobs })
        return {
          rootJobId: wf.rootJob?.id ?? '',
          rootJobType: wf.rootJob?.type ?? '',
          rootJobStatus: wf.rootJob?.status ?? '',
          totalJobs: seg.total,
          completedJobs: seg.completed,
          failedJobs: seg.failed,
          runningJobs: seg.running,
          segmentRunningJobs: seg.runningBar,
          pendingJobs: seg.other,
          seg,
          strategy: wf.strategy,
          createdAt: toDate(wf.rootJob?.createdAt),
        }
      })
      return { items, total: Number(response.total) }
    },
    intervalMs: routePollMs,
    frozen: liveFrozen,
  })
  let workflows = $derived(workflowsRes.data?.items ?? [])
  let total = $derived(workflowsRes.data?.total ?? 0)
  let loading = $derived(workflowsRes.loading)
  let error = $derived(workflowsRes.error)

  let totalPages = $derived(Math.max(1, Math.ceil(total / limit)))
  let rangeStart = $derived(total === 0 ? 0 : Math.min((page - 1) * limit + 1, total))
  let rangeEnd = $derived(Math.min(page * limit, total))
  let filteredWorkflows = $derived.by(() => {
    const query = searchQuery.trim().toLowerCase()
    const rows = query
      ? workflows.filter(wf =>
          wf.rootJobId.toLowerCase().includes(query) ||
          wf.rootJobType.toLowerCase().includes(query) ||
          wf.strategy.toLowerCase().includes(query)
        )
      : workflows

    return rows.slice().sort((a, b) => {
      if (sortKey === 'failures') return b.failedJobs - a.failedJobs || compareAge(a, b)
      if (sortKey === 'progress') return progressPct(b.seg) - progressPct(a.seg) || compareAge(a, b)
      return compareAge(a, b)
    })
  })

  function toDate(value: { toDate?: () => Date } | undefined): Date | null {
    if (!value?.toDate) return null
    const date = value.toDate()
    return Number.isNaN(date.getTime()) ? null : date
  }

  function compareAge(a: WorkflowItem, b: WorkflowItem): number {
    return (b.createdAt?.getTime() ?? 0) - (a.createdAt?.getTime() ?? 0)
  }

  function syncHash() {
    const params = new URLSearchParams()
    if (statusFilter) params.set('status', statusFilter)
    if (searchQuery) params.set('search', searchQuery)
    if (sortKey !== 'age') params.set('sort', sortKey)
    if (page > 1) params.set('page', String(page))
    window.location.hash = params.toString() ? `#/workflows?${params.toString()}` : '#/workflows'
  }

  function seedFromHash() {
    const query = window.location.hash.split('?')[1] ?? ''
    const params = new URLSearchParams(query)
    statusFilter = params.get('status') || ''
    searchQuery = params.get('search') || ''
    const nextSort = params.get('sort')
    sortKey = nextSort === 'failures' || nextSort === 'progress' ? nextSort : 'age'
    page = Math.max(1, Number(params.get('page') || 1) || 1)
  }

  const applyFilters = createResetDebounce((resetPage) => {
    if (resetPage) page = 1
    syncHash()
    void loadWorkflows()
  }, 250)

  function scheduleApply(resetPage = true) {
    applyFilters.call(resetPage)
  }

  function clearFilters() {
    applyFilters.cancel()
    searchQuery = ''
    statusFilter = ''
    sortKey = 'age'
    page = 1
    syncHash()
    void loadWorkflows()
  }


  // Page and filter changes supersede any in-flight request and show skeletons;
  // the background poll and live events refresh in place.
  function loadWorkflows() {
    return workflowsRes.refresh({ restart: true, foreground: true })
  }

  function segmentStyle(count: number, totalJobs: number): string {
    return `width:${segmentPct(count, totalJobs)}%;`
  }

  function nextPage() {
    if (page >= totalPages) return
    page += 1
    syncHash()
    void loadWorkflows()
  }

  function previousPage() {
    if (page <= 1) return
    page -= 1
    syncHash()
    void loadWorkflows()
  }

  onMount(() => {
    seedFromHash()
    workflowsRes.start()
    const unbind = bindLive(workflowsRes, isJobEvent)
    return () => {
      unbind()
      applyFilters.cancel()
      workflowsRes.dispose()
    }
  })
</script>

<div class="workflows-page">
  <PageHeader title="Workflows" />

  <div class="filters" aria-label="Workflow filters">
    <Input
      class="filter-input"
      name="search"
      type="search"
      label="Search workflows"
      placeholder="Search workflows..."
      bind:value={searchQuery}
      oninput={() => scheduleApply()}
    />
    <Select
      class="filter-select"
      label="Filter by status"
      options={statusSelectOptions}
      bind:value={statusFilter}
      onchange={() => scheduleApply()}
    />
    <Select
      class="filter-select"
      label="Sort workflows"
      options={sortOptions}
      bind:value={sortKey}
      onchange={() => scheduleApply(false)}
    />
    <Button variant="ghost" class="btn-clear" onclick={clearFilters}>Clear</Button>
  </div>

  {#if error}
    <div class="error" role="alert">{error}</div>
  {/if}

  {#if loading}
    <div class="workflow-list" aria-label="Loading workflows">
      {#each Array.from({ length: 3 }) as _}
        <div class="workflow-card skeleton-card"></div>
      {/each}
    </div>
  {:else if filteredWorkflows.length === 0}
    <EmptyState title="No workflows" hint="No workflows match the current filters." />
  {:else}
    <div class="workflow-list">
      {#each filteredWorkflows as wf}
        <a
          href={workflowHref(wf.rootJobId)}
          class="workflow-card"
          class:has-failures={wf.failedJobs > 0}
          aria-label="View workflow {wf.rootJobType}"
        >
          <div class="card-header">
            <div class="card-title">
              <span class="job-type">{wf.rootJobType || 'unknown'}</span>
              {#if wf.strategy}
                <span class="strategy-badge">{wf.strategy}</span>
              {/if}
            </div>
            <StatusBadge status={wf.rootJobStatus} />
          </div>

          <div class="progress-section">
            <div
              class="progress-bar"
              role="progressbar"
              aria-valuenow={progressPct(wf.seg)}
              aria-valuemin={0}
              aria-valuemax={100}
              aria-label={progressWords(wf.seg)}
            >
              <div class="bar bar-completed" style={segmentStyle(wf.completedJobs, wf.totalJobs)}></div>
              <div class="bar bar-failed" style={segmentStyle(wf.failedJobs, wf.totalJobs)}></div>
              <div class="bar bar-running" style={segmentStyle(wf.segmentRunningJobs, wf.totalJobs)}></div>
              <div class="bar bar-pending" style={segmentStyle(wf.pendingJobs, wf.totalJobs)}></div>
            </div>
            <div class="progress-text" title={wf.seg.clamped ? 'The server reported more jobs than the total; the bar is clamped to fit.' : undefined}>
              <span>{wf.completedJobs}/{wf.totalJobs} completed</span>
              {#if wf.failedJobs > 0}
                <span class="failed-count">{wf.failedJobs} failed</span>
              {/if}
              {#if wf.runningJobs > 0}
                <span title="Running and pending jobs together: the server's roll-up does not split them.">{wf.runningJobs} in progress</span>
              {/if}
              {#if wf.pendingJobs > 0}
                <span title="Neither completed, failed nor in progress (for example cancelled).">{wf.pendingJobs} other</span>
              {/if}
              {#if wf.seg.clamped}
                <span class="clamped">counts exceed total</span>
              {/if}
            </div>
          </div>

          <div class="card-footer">
            <span class="created-time"><RelativeTime ts={wf.createdAt} mode="rel" /></span>
          </div>
        </a>
      {/each}
    </div>
  {/if}

  <div class="pagination">
    <span>Showing {rangeStart}-{rangeEnd} of {total}</span>
    <div class="pagination-buttons">
      <Button variant="secondary" disabled={page <= 1} onclick={previousPage}>Previous</Button>
      <span class="page-info">Page {page} of {totalPages}</span>
      <Button variant="secondary" disabled={page >= totalPages} onclick={nextPage}>Next</Button>
    </div>
  </div>
</div>

<style>
  .workflows-page {
    display: grid;
    gap: var(--sp-4);
  }


  .filters {
    display: flex;
    flex-wrap: wrap;
    gap: var(--sp-2);
    align-items: center;
  }

  .filters :global(.filter-input) {
    width: 220px;
  }

  .workflow-list {
    display: grid;
    gap: var(--sp-3);
  }

  .workflow-card {
    display: block;
    padding: var(--sp-4);
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    color: inherit;
    text-decoration: none;
    box-shadow: inset 0 1px 0 var(--inset-sheen);
    transition: border-color var(--dur-instant) var(--ease), background var(--dur-instant) var(--ease);
  }

  .workflow-card:hover,
  .workflow-card:focus-visible {
    border-color: var(--hairline-strong);
    background: color-mix(in srgb, var(--bg-raised) 86%, var(--bg-sunken));
  }

  .workflow-card.has-failures {
    border-color: color-mix(in srgb, var(--sig-danger) 45%, var(--hairline));
  }

  .card-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-3);
    margin-bottom: var(--sp-3);
  }

  .card-title {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--sp-2);
    min-width: 0;
  }

  .job-type {
    color: var(--fg-primary);
    font-size: var(--fs-emph);
    font-weight: var(--fw-head);
  }

  .strategy-badge {
    display: inline-flex;
    align-items: center;
    min-height: 20px;
    padding: 0 var(--sp-2);
    border: var(--border);
    border-radius: var(--radius-chip);
    background: var(--bg-sunken);
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    font-feature-settings: var(--num);
    text-transform: lowercase;
  }

  .progress-section {
    display: grid;
    gap: var(--sp-2);
    margin-bottom: var(--sp-3);
  }

  .progress-bar {
    display: flex;
    width: 100%;
    height: 8px;
    overflow: hidden;
    border: var(--border);
    border-radius: var(--radius-chip);
    background: var(--bg-sunken);
  }

  .bar {
    height: 100%;
    min-width: 0;
    transition: width var(--dur-settle) var(--ease);
  }

  .bar-completed {
    background: var(--sig-ok);
  }

  /* A pattern as well as red, so failure reads without colour. */
  .bar-failed {
    background: repeating-linear-gradient(135deg, var(--sig-danger) 0 var(--sp-1), color-mix(in srgb, var(--sig-danger) 55%, var(--bg-sunken)) var(--sp-1) var(--sp-2));
  }

  .bar-running {
    background: var(--sig-info);
  }

  /* The remainder is not "pending": the roll-up leaves cancelled jobs here, so it is neutral, not amber. */
  .bar-pending {
    background: var(--sig-neutral);
  }

  .progress-text {
    display: flex;
    flex-wrap: wrap;
    gap: var(--sp-3);
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    font-feature-settings: var(--num);
  }

  .failed-count {
    color: var(--sig-danger);
    font-weight: var(--fw-head);
  }

  .clamped {
    color: var(--sig-warn);
  }

  .card-footer {
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  .created-time {
    color: var(--fg-secondary);
  }

  .pagination {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: var(--sp-3);
    color: var(--fg-secondary);
  }

  .pagination-buttons {
    display: flex;
    gap: var(--sp-2);
    align-items: center;
  }

  .page-info {
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
  }

  .skeleton-card {
    min-height: 116px;
    background: linear-gradient(90deg, var(--bg-raised), var(--bg-sunken), var(--bg-raised));
    animation: shimmer var(--dur-sweep) var(--ease) infinite alternate;
  }

  .error {
    padding: var(--sp-3);
    border: 1px solid var(--sig-danger);
    border-radius: var(--radius-input);
    background: var(--sig-danger-bg);
    color: var(--sig-danger);
  }

  @keyframes shimmer {
    from { opacity: 0.45; }
    to { opacity: 1; }
  }

  @media (max-width: 767px) {
    .filters :global(.filter-input),
    .filters :global(.filter-select) {
      width: 100%;
    }

    .card-header,
    .pagination {
      align-items: flex-start;
      flex-direction: column;
    }
  }
</style>
