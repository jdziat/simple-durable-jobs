<script lang="ts">
  import PageHeader from '../lib/components/PageHeader.svelte'
  import { onMount } from 'svelte'
  import { jobsClient } from '../lib/client'
  import DataTable, { type Column } from '../lib/components/DataTable.svelte'
  import EmptyState from '../lib/components/EmptyState.svelte'
  import Input from '../lib/components/Input.svelte'
  import RelativeTime from '../lib/components/RelativeTime.svelte'
  import { cronToProse } from '../lib/cron'
  import { absolute, countdown } from '../lib/time'
  import { POLL_INTERVAL_MS } from '../lib/statusStrip'
  import { toast } from '../lib/stores/toast.svelte'
  import { createErrorNotifier } from '../lib/stores/errorNotifier'
  import { createResource } from '../lib/stores/resource.svelte'
  import { bindLive, liveFrozen } from '../lib/stores/liveEvents.svelte'

  type TimeValue = Date | null
  type SortableScheduleKey = 'name' | 'schedule' | 'queue' | 'nextRun' | 'lastRun'
  type ProtoTimestamp = { toDate?: () => Date }

  type ScheduledJob = {
    name: string
    schedule: string
    scheduleProse: string
    queue: string
    nextRun: TimeValue
    lastRun: TimeValue
    overdue: boolean
    missedFires: number
    expectedLastRun: TimeValue
    neverFires: boolean
  }

  const columns: Column[] = [
    { key: 'name', label: 'Name', sortable: true },
    { key: 'schedule', label: 'Cron', sortable: true },
    { key: 'queue', label: 'Queue', sortable: true },
    { key: 'nextRun', label: 'Next Run', sortable: true },
    { key: 'lastRun', label: 'Last Run', sortable: true },
    { key: 'health', label: 'Health' },
  ]

  const scheduledRes = createResource<ScheduledJob[]>({
    fetcher: async (signal) => {
      const response = await jobsClient.listScheduledJobs({}, { signal })
      return response.jobs.map(job => ({
        name: job.name,
        schedule: job.schedule,
        scheduleProse: cronToProse(job.schedule),
        queue: job.queue,
        nextRun: toDate(job.nextRun),
        lastRun: toDate(job.lastRun),
        overdue: job.overdue,
        missedFires: Number(job.missedFires),
        neverFires: job.neverFires,
        expectedLastRun: toDate(job.expectedLastRun),
      }))
    },
    // Not routePollMs: nothing on the event stream announces a cron boundary or a
    // schedule edit, so next-run/last-run only stay true by polling. Keep it at 5s
    // even while the stream is live.
    intervalMs: POLL_INTERVAL_MS,
    frozen: liveFrozen,
  })
  let scheduledJobs = $derived(scheduledRes.data ?? [])
  let loading = $derived(scheduledRes.loading)
  let error = $derived(scheduledRes.error)
  // Toast once per new failure, not on every failed poll.
  const notifyError = createErrorNotifier((msg) => toast.push({ kind: 'err', msg }))
  $effect(() => notifyError(scheduledRes.error))
  let sortKey = $state<SortableScheduleKey>('nextRun')
  let sortDir = $state<'asc' | 'desc'>('asc')
  let filterName = $state('')
  let filterQueue = $state('')
  let now = $state(Date.now())
  let tickTimer: ReturnType<typeof setInterval> | null = null

  let filteredJobs = $derived(
    scheduledJobs.filter(job => {
      if (filterName && !job.name.toLowerCase().includes(filterName.toLowerCase())) return false
      if (filterQueue && !job.queue.toLowerCase().includes(filterQueue.toLowerCase())) return false
      return true
    })
  )

  let sortedJobs = $derived(
    filteredJobs.slice().sort((a, b) => compareValue(sortValue(a, sortKey), sortValue(b, sortKey)))
  )

  function toDate(value: ProtoTimestamp | undefined): Date | null {
    if (!value?.toDate) return null
    const date = value.toDate()
    return Number.isNaN(date.getTime()) ? null : date
  }

  function sortValue(job: ScheduledJob, key: SortableScheduleKey): string | number | null {
    if (key === 'nextRun' || key === 'lastRun') return job[key]?.getTime() ?? null
    return job[key]
  }

  function compareValue(aVal: string | number | null, bVal: string | number | null): number {
    if (aVal === null) return sortDir === 'asc' ? 1 : -1
    if (bVal === null) return sortDir === 'asc' ? -1 : 1
    if (typeof aVal === 'string' && typeof bVal === 'string') {
      return sortDir === 'asc' ? aVal.localeCompare(bVal) : bVal.localeCompare(aVal)
    }
    return sortDir === 'asc' ? Number(aVal) - Number(bVal) : Number(bVal) - Number(aVal)
  }

  function handleSort(key: string) {
    if (!['name', 'schedule', 'queue', 'nextRun', 'lastRun'].includes(key)) return
    const nextKey = key as SortableScheduleKey
    if (sortKey === nextKey) {
      sortDir = sortDir === 'asc' ? 'desc' : 'asc'
    } else {
      sortKey = nextKey
      sortDir = 'asc'
    }
  }

  function nextRunLabel(ts: TimeValue): string {
    now
    if (!ts) return '—'
    return `${countdown(ts)} · ${absolute(ts)}`
  }

  function missedFireLabel(count: number): string {
    return `${count} missed`
  }

  function healthTitle(job: ScheduledJob): string | undefined {
    if (job.neverFires) {
      return 'This schedule has no future boundary — the expression can never match. The worker skips it permanently; it is not a worker fault.'
    }
    if (!job.overdue) return undefined
    const expected = job.expectedLastRun ? `Expected ${absolute(job.expectedLastRun)} · ` : ''
    return `${expected}${missedFireLabel(job.missedFires)} — the scheduler/worker may not be running`
  }

  onMount(() => {
    scheduledRes.start()
    // No job-event binding: nothing on the stream announces a cron boundary or a
    // schedule edit, and a busy queue would turn every job event into a refetch of
    // this list. The 5s poll keeps it true; a resume from paused still catches up.
    const unbind = bindLive(scheduledRes, () => false)
    tickTimer = setInterval(() => {
      now = Date.now()
    }, 1000)
    return () => {
      unbind()
      scheduledRes.dispose()
      if (tickTimer) clearInterval(tickTimer)
      tickTimer = null
    }
  })
</script>

<div class="scheduled-page">
  <PageHeader title="Scheduled" />

  <div class="filters" aria-label="Scheduled job filters">
    <Input
      class="filter-input"
      name="name"
      type="search"
      label="Filter scheduled jobs by name"
      placeholder="Filter by name..."
      bind:value={filterName}
    />
    <Input
      class="filter-input"
      name="queue"
      type="search"
      label="Filter scheduled jobs by queue"
      placeholder="Filter by queue..."
      bind:value={filterQueue}
    />
  </div>

  {#if error}
    <div class="error" role="alert">{error}</div>
  {/if}

  {#snippet emptyState()}
    <EmptyState
      title={scheduledJobs.length === 0 ? 'No scheduled jobs' : 'No scheduled jobs match'}
      hint={scheduledJobs.length === 0 ? 'Register recurring work with the queue scheduling API.' : 'Adjust the name or queue filters.'}
      code={scheduledJobs.length === 0 ? 'queue.Schedule()' : undefined}
    />
  {/snippet}

  {#snippet cell(job: ScheduledJob, column: Column)}
    {#if column.key === 'name'}
      <span class="job-name">{job.name}</span>
    {:else if column.key === 'schedule'}
      <div class="cron-cell">
        <code>{job.schedule}</code>
        <span>{job.scheduleProse}</span>
      </div>
    {:else if column.key === 'queue'}
      <span class="mono">{job.queue || '—'}</span>
    {:else if column.key === 'nextRun'}
      <span class="time-cell">{nextRunLabel(job.nextRun)}</span>
    {:else if column.key === 'lastRun'}
      {#if job.lastRun}
        <RelativeTime ts={job.lastRun} mode="both" live />
      {:else}
        <span class="muted">—</span>
      {/if}
    {:else if column.key === 'health'}
      {#if job.neverFires}
        <span class="health-badge health-never" title={healthTitle(job)} aria-label={healthTitle(job)}>
          Never fires
        </span>
      {:else if job.overdue}
        <span class="health-badge health-overdue" title={healthTitle(job)} aria-label={healthTitle(job)}>
          {job.missedFires > 0 ? `Overdue · ${missedFireLabel(job.missedFires)}` : 'Overdue'}
        </span>
      {:else}
        <span class="health-badge health-ok">On track</span>
      {/if}
    {/if}
  {/snippet}

  <DataTable
    class="scheduled-table"
    {columns}
    rows={sortedJobs}
    {loading}
    rowKey={(job) => job.name}
    sort={{ key: sortKey, dir: sortDir }}
    onSort={handleSort}
    {emptyState}
    {cell}
  />

  {#if !loading && scheduledJobs.length > 0}
    <div class="summary">
      Showing {sortedJobs.length} of {scheduledJobs.length} scheduled jobs
    </div>
  {/if}
</div>

<style>
  .scheduled-page {
    display: grid;
    gap: var(--sp-4);
  }


  .filters {
    display: flex;
    gap: var(--sp-2);
    flex-wrap: wrap;
    align-items: center;
  }

  .filters :global(.filter-input) {
    width: 200px;
  }

  .error {
    padding: var(--sp-3);
    border: 1px solid var(--sig-danger);
    border-radius: var(--radius-input);
    background: var(--sig-danger-bg);
    color: var(--sig-danger);
  }

  .job-name {
    font-weight: var(--fw-head);
  }

  .cron-cell {
    display: grid;
    gap: var(--sp-1);
  }

  .cron-cell code,
  .mono,
  .time-cell,
  .muted,
  .health-badge {
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
  }

  .cron-cell code {
    width: max-content;
    padding: 1px var(--sp-2);
    border: var(--border);
    border-radius: var(--radius-input);
    background: var(--bg-sunken);
    color: var(--fg-primary);
    font-size: var(--fs-label);
  }

  .cron-cell span,
  .muted,
  .summary {
    color: var(--fg-secondary);
  }

  .time-cell {
    white-space: nowrap;
  }

  .health-badge {
    display: inline-flex;
    align-items: center;
    min-height: 20px;
    padding: 0 var(--sp-2);
    border-radius: var(--radius-chip);
    font-size: var(--fs-label);
    line-height: 1;
    white-space: nowrap;
  }

  .health-ok {
    color: var(--fg-secondary);
  }

  .health-never {
    border: 1px solid color-mix(in srgb, var(--sig-danger) 55%, transparent);
    background: var(--sig-danger-bg);
    color: var(--sig-danger);
  }

  .health-overdue {
    border: 1px solid color-mix(in srgb, var(--sig-warn) 55%, transparent);
    background: var(--sig-warn-bg);
    color: var(--sig-warn);
  }

  .summary {
    font-size: var(--fs-label);
  }

  @media (max-width: 767px) {
    .filters :global(.filter-input) {
      width: 100%;
    }
  }
</style>
