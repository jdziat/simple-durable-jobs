<script lang="ts">
  import PageHeader from '../lib/components/PageHeader.svelte'
  import { onMount } from 'svelte'
  import { jobsClient } from '../lib/client'
  import { deltaFlash } from '../lib/actions/deltaFlash'
  import AgeHeat from '../lib/components/AgeHeat.svelte'
  import Button from '../lib/components/Button.svelte'
  import ConfirmDialog from '../lib/components/ConfirmDialog.svelte'
  import DataTable, { type Column } from '../lib/components/DataTable.svelte'
  import EmptyState from '../lib/components/EmptyState.svelte'
  import Sparkline from '../lib/components/Sparkline.svelte'
  import Input from '../lib/components/Input.svelte'
  import StatusBadge from '../lib/components/StatusBadge.svelte'
  import { statusToken } from '../lib/status'
  import { toast } from '../lib/stores/toast.svelte'
  import { createErrorNotifier } from '../lib/stores/errorNotifier'
  import { createResource } from '../lib/stores/resource.svelte'
  import { HOT_STATS_SETTLE_MS } from '../lib/statusStrip'
  import { bindLive, isJobOrQueueEvent, liveFrozen, routePollMs } from '../lib/stores/liveEvents.svelte'

  type QueueCountKey = 'pending' | 'running' | 'retrying' | 'waiting' | 'completed' | 'failed' | 'paused' | 'cancelled' | 'total'
  type SortableQueueKey = 'name' | QueueCountKey
  type PurgeStatus = 'failed' | 'completed'

  type QueueItem = {
    name: string
    pending: number
    running: number
    completed: number
    failed: number
    paused: number
    retrying: number
    waiting: number
    cancelled: number
    total: number
    isPaused: boolean
    oldestPendingAt: Date | null
    composition: number[]
  }

  type ProtoTimestamp = { toDate?: () => Date }

  type ConfirmState = {
    queue: QueueItem
    status: PurgeStatus
    count: number
  } | null

  const columns: Column[] = [
    { key: 'name', label: 'Queue', sortable: true },
    { key: 'pending', label: 'Pending', align: 'right', sortable: true },
    { key: 'running', label: 'Running', align: 'right', sortable: true },
    { key: 'retrying', label: 'Retrying', align: 'right', sortable: true },
    { key: 'waiting', label: 'Waiting', align: 'right', sortable: true },
    { key: 'completed', label: 'Completed', align: 'right', sortable: true },
    { key: 'failed', label: 'Failed', align: 'right', sortable: true },
    { key: 'paused', label: 'Paused', align: 'right', sortable: true },
    { key: 'cancelled', label: 'Cancelled', align: 'right', sortable: true },
    { key: 'total', label: 'Total', align: 'right', sortable: true },
    { key: 'backlogAge', label: 'Backlog Age', align: 'right' },
    { key: 'composition', label: 'Composition' },
    { key: 'actions', label: 'Actions' },
  ]

  const queuesRes = createResource<QueueItem[]>({
    fetcher: async (signal) => {
      const response = await jobsClient.listQueues({}, { signal })
      return response.queues.map(q => {
        const pending = numberValue(q.pending)
        const running = numberValue(q.running)
        const completed = numberValue(q.completed)
        const failed = numberValue(q.failed)
        const paused = numberValue(q.paused)
        const retrying = numberValue(q.retrying)
        const waiting = numberValue(q.waiting)
        const cancelled = numberValue(q.cancelled)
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
          total: pending + running + retrying + waiting + completed + failed + paused + cancelled,
          isPaused: q.isPaused,
          oldestPendingAt: toDate(q.oldestPendingAt),
          // Honest micro-chart: QueueStats exposes only a point-in-time status
          // distribution, not throughput history. This snapshot is labeled as
          // composition so it cannot be mistaken for fabricated time-series data.
          composition: [pending, running, retrying, waiting, completed, failed, paused, cancelled],
        }
      })
    },
    intervalMs: routePollMs,
    settleAfterMs: HOT_STATS_SETTLE_MS,
    frozen: liveFrozen,
  })
  let queues = $derived(queuesRes.data ?? [])
  let loading = $derived(queuesRes.loading)
  let error = $derived(queuesRes.error)
  // Toast once per new failure, not on every failed poll.
  const notifyError = createErrorNotifier((msg) => toast.push({ kind: 'err', msg }))
  $effect(() => notifyError(queuesRes.error))
  let sortKey = $state<SortableQueueKey>('name')
  let sortDir = $state<'asc' | 'desc'>('asc')
  let filterName = $state('')
  let confirmState = $state<ConfirmState>(null)

  let filteredQueues = $derived(
    queues.filter(q => filterName === '' || q.name.toLowerCase().includes(filterName.toLowerCase()))
  )

  let sortedQueues = $derived(
    filteredQueues.slice().sort((a, b) => {
      const aVal = a[sortKey]
      const bVal = b[sortKey]
      if (typeof aVal === 'string' && typeof bVal === 'string') {
        return sortDir === 'asc' ? aVal.localeCompare(bVal) : bVal.localeCompare(aVal)
      }
      return sortDir === 'asc' ? Number(aVal) - Number(bVal) : Number(bVal) - Number(aVal)
    })
  )

  let totals = $derived(
    queues.reduce(
      (acc, queue) => ({
        pending: acc.pending + queue.pending,
        running: acc.running + queue.running,
        completed: acc.completed + queue.completed,
        failed: acc.failed + queue.failed,
        paused: acc.paused + queue.paused,
        retrying: acc.retrying + queue.retrying,
        waiting: acc.waiting + queue.waiting,
        cancelled: acc.cancelled + queue.cancelled,
        total: acc.total + queue.total,
      }),
      { pending: 0, running: 0, completed: 0, failed: 0, paused: 0, retrying: 0, waiting: 0, cancelled: 0, total: 0 }
    )
  )

  function numberValue(value: unknown): number {
    return Number(value ?? 0)
  }

  function toDate(value: ProtoTimestamp | undefined): Date | null {
    if (!value?.toDate) return null
    const date = value.toDate()
    return Number.isNaN(date.getTime()) ? null : date
  }

  function handleSort(key: string) {
    if (!['name', 'pending', 'running', 'retrying', 'waiting', 'completed', 'failed', 'paused', 'cancelled', 'total'].includes(key)) return
    const nextKey = key as SortableQueueKey
    if (sortKey === nextKey) {
      sortDir = sortDir === 'asc' ? 'desc' : 'asc'
    } else {
      sortKey = nextKey
      sortDir = nextKey === 'name' ? 'asc' : 'desc'
    }
  }

  async function loadQueues() {
    // settle: ListQueues is served from the server's 2s stats cache, so a read
    // right after a pause/resume/purge can still show the old state.
    await queuesRes.refresh({ restart: true, settle: true })
  }

  async function pauseQueue(name: string) {
    try {
      await jobsClient.pauseQueue({ name })
      toast.push({ kind: 'ok', msg: `queue "${name}" paused` })
      await loadQueues()
    } catch (e) {
      toast.push({ kind: 'err', msg: e instanceof Error ? e.message : 'Failed to pause queue' })
    }
  }

  async function resumeQueue(name: string) {
    try {
      await jobsClient.resumeQueue({ name })
      toast.push({ kind: 'ok', msg: `queue "${name}" resumed` })
      await loadQueues()
    } catch (e) {
      toast.push({ kind: 'err', msg: e instanceof Error ? e.message : 'Failed to resume queue' })
    }
  }

  function openPurge(event: MouseEvent, queue: QueueItem, status: PurgeStatus) {
    event.stopPropagation()
    confirmState = {
      queue,
      status,
      count: status === 'failed' ? queue.failed : queue.completed,
    }
  }

  async function confirmPurge() {
    if (!confirmState) return
    const { queue, status } = confirmState
    confirmState = null
    try {
      const response = await jobsClient.purgeQueue({ name: queue.name, status })
      const deleted = numberValue(response.deleted)
      toast.push({ kind: 'ok', msg: `deleted ${deleted} ${status} jobs` })
      await loadQueues()
    } catch (e) {
      toast.push({ kind: 'err', msg: e instanceof Error ? e.message : 'Failed to purge queue' })
    }
  }

  function drillIntoQueue(queue: QueueItem) {
    window.location.hash = `#/jobs?queue=${encodeURIComponent(queue.name)}`
  }

  function countStyle(key: QueueCountKey, value: number): string {
    if (value === 0 || key === 'total' || key === 'completed') return ''
    return `color:${statusToken(key).color};`
  }

  onMount(() => {
    queuesRes.start()
    const unbind = bindLive(queuesRes, isJobOrQueueEvent)
    return () => {
      unbind()
      queuesRes.dispose()
    }
  })
</script>

<div class="queues-page">
  <PageHeader title="Queues" />

  <div class="filters" aria-label="Queue filters">
    <Input
      class="filter-input"
      name="filter"
      type="search"
      label="Filter queues by name"
      placeholder="Filter by name..."
      bind:value={filterName}
    />
  </div>

  {#if error}
    <div class="error" role="alert">{error}</div>
  {/if}

  {#snippet emptyState()}
    <EmptyState title="No queues" hint="No queues match the current filter." />
  {/snippet}

  {#snippet cell(queue: QueueItem, column: Column)}
    {#if column.key === 'name'}
      <div class="queue-name">
        <span class="mono">{queue.name}</span>
        {#if queue.isPaused}
          <StatusBadge status="paused" class="badge-paused" />
        {/if}
      </div>
    {:else if column.key === 'pending' || column.key === 'running' || column.key === 'retrying' || column.key === 'waiting' || column.key === 'completed' || column.key === 'failed' || column.key === 'paused' || column.key === 'cancelled' || column.key === 'total'}
      {@const value = queue[column.key]}
      <span
        class:total={column.key === 'total'}
        class="num"
        style={countStyle(column.key, value)}
        use:deltaFlash={value}
      >{value}</span>
    {:else if column.key === 'backlogAge'}
      {#if queue.oldestPendingAt}
        <AgeHeat ts={queue.oldestPendingAt} />
      {:else}
        <span class="data-gap">—</span>
      {/if}
    {:else if column.key === 'composition'}
      <div class="spark-cell" title="Snapshot of pending, running, retrying, waiting, completed, failed, paused, cancelled counts.">
        <Sparkline data={queue.composition} color={queue.failed > 0 ? 'var(--sig-danger)' : 'var(--fg-secondary)'} label={`Status composition for ${queue.name}`} />
      </div>
    {:else if column.key === 'actions'}
      <div class="actions" role="presentation" onclick={(event) => event.stopPropagation()} onkeydown={(event) => event.stopPropagation()}>
        {#if queue.isPaused}
          <Button variant="secondary" size="sm" class="btn-resume-queue" onclick={() => resumeQueue(queue.name)}>Resume Queue</Button>
        {:else}
          <Button variant="secondary" size="sm" class="btn-pause-queue" onclick={() => pauseQueue(queue.name)}>Pause Queue</Button>
        {/if}
        {#if queue.failed > 0}
          <Button variant="destructive" size="sm" class="btn-purge" onclick={(event) => openPurge(event, queue, 'failed')}>Purge Failed</Button>
        {/if}
        {#if queue.completed > 0}
          <Button variant="destructive" size="sm" class="btn-purge-secondary" onclick={(event) => openPurge(event, queue, 'completed')}>Purge Completed</Button>
        {/if}
      </div>
    {/if}
  {/snippet}

  <DataTable
    class="queues-table"
    {columns}
    rows={sortedQueues}
    {loading}
    rowKey={(queue) => queue.name}
    onRowClick={drillIntoQueue}
    sort={{ key: sortKey, dir: sortDir }}
    onSort={handleSort}
    {emptyState}
    {cell}
  />

  {#if !loading && queues.length > 0}
    <!-- Fleet-wide sums (all queues), deliberately NOT the filtered subset:
         labeled so a filtered view can't read as a mismatch. -->
    <div class="totals-footer" aria-label="All-queue totals">
      <span class="totals-label">All queues</span>
      <span><span class="num" use:deltaFlash={totals.pending}>{totals.pending}</span> pending</span>
      <span><span class="num" use:deltaFlash={totals.running}>{totals.running}</span> running</span>
      <span><span class="num" style={countStyle('retrying', totals.retrying)} use:deltaFlash={totals.retrying}>{totals.retrying}</span> retrying</span>
      <span><span class="num" style={countStyle('waiting', totals.waiting)} use:deltaFlash={totals.waiting}>{totals.waiting}</span> waiting</span>
      <span><span class="num" use:deltaFlash={totals.completed}>{totals.completed}</span> completed</span>
      <span><span class="num" style={countStyle('failed', totals.failed)} use:deltaFlash={totals.failed}>{totals.failed}</span> failed</span>
      <span><span class="num" style={countStyle('paused', totals.paused)} use:deltaFlash={totals.paused}>{totals.paused}</span> paused</span>
      <span><span class="num" style={countStyle('cancelled', totals.cancelled)} use:deltaFlash={totals.cancelled}>{totals.cancelled}</span> cancelled</span>
      <span><span class="num total" use:deltaFlash={totals.total}>{totals.total}</span> total</span>
    </div>
  {/if}

  <div class="summary">
    Showing {sortedQueues.length} of {queues.length} queues
  </div>

  {#if confirmState}
    <ConfirmDialog
      title={`Purge ${confirmState.status} jobs`}
      body={`Purge ${confirmState.status} jobs from "${confirmState.queue.name}"?`}
      blastRadius={`This permanently deletes ${confirmState.count} ${confirmState.status} jobs from "${confirmState.queue.name}". This cannot be undone.`}
      confirmWord={confirmState.queue.name}
      confirmLabel={`Purge ${confirmState.status}`}
      onConfirm={confirmPurge}
      onCancel={() => { confirmState = null }}
    />
  {/if}
</div>

<style>
  .queues-page {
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
    width: 220px;
  }

  .error {
    padding: var(--sp-3);
    border: 1px solid var(--sig-danger);
    border-radius: var(--radius-input);
    background: var(--sig-danger-bg);
    color: var(--sig-danger);
  }

  .queue-name,
  .actions {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-2);
  }

  .actions {
    flex-wrap: wrap;
  }

  .mono,
  .num,
  .data-gap {
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
  }

  .num {
    display: inline-block;
    min-width: 3ch;
    color: var(--fg-primary);
    text-align: right;
    font-variant-numeric: tabular-nums;
  }

  .total {
    font-weight: var(--fw-head);
  }

  .data-gap {
    color: var(--fg-secondary);
  }

  .spark-cell {
    display: inline-block;
  }

  :global(.queues-table .flash),
  .totals-footer :global(.flash) {
    animation: cellFlash var(--dur-quick) var(--ease) 1;
  }

  .totals-footer {
    display: flex;
    gap: var(--sp-4);
    flex-wrap: wrap;
    align-items: center;
    padding: var(--sp-3);
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    color: var(--fg-secondary);
    box-shadow: inset 0 1px 0 var(--inset-sheen);
    font-size: var(--fs-label);
  }

  .totals-label {
    color: var(--fg-primary);
    font-weight: var(--fw-head);
    text-transform: uppercase;
    letter-spacing: 0.06em;
  }

  .summary {
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  @keyframes cellFlash {
    from { background: var(--accent-ring); }
    to { background: transparent; }
  }

  @media (max-width: 767px) {
    .filters :global(.filter-input) {
      width: 100%;
    }
  }
</style>
