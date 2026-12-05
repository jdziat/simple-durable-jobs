<script lang="ts">
  import { onMount } from 'svelte'
  import { deltaFlash } from '../lib/actions/deltaFlash'
  import Button from '../lib/components/Button.svelte'
  import ConfirmDialog from '../lib/components/ConfirmDialog.svelte'
  import EmptyState from '../lib/components/EmptyState.svelte'
  import Input from '../lib/components/Input.svelte'
  import LoadFailure from '../lib/components/LoadFailure.svelte'
  import PageHeader from '../lib/components/PageHeader.svelte'
  import Select from '../lib/components/Select.svelte'
  import StaleChip from '../lib/components/StaleChip.svelte'
  import { QUEUES } from '../lib/loadError'
  import { loadFailedTitle, setDocumentTitle, titleForPath } from '../lib/pageTitle'
  import { OPEN_WORK_NOTE, PAUSED_JOBS_NOTE, purgeScope, queueBacklog, retryConfirmCopy, sortSelect } from '../lib/queuesModel'
  import MixKey from './queues/MixKey.svelte'
  import QueuesTable from './queues/QueuesTable.svelte'
  import { createQueuesPage } from './queues/queuesPage.svelte'

  // The route renders; queues/queuesPage.svelte.ts decides, lib/queuesModel.ts holds the rules.
  const page = createQueuesPage()

  let narrow = $state(window.matchMedia('(max-width: 639px)').matches)
  let confirm = $derived(page.confirm)
  let failedFirstLoad = $derived(!page.hasData && page.error !== null)
  let totals = $derived(page.totals)
  let sort = $derived(sortSelect(page.view))
  let openWork = $derived(queueBacklog(totals))

  $effect(() => {
    setDocumentTitle(failedFirstLoad ? loadFailedTitle('queues') : titleForPath('/queues'))
  })

  onMount(() => {
    const query = window.matchMedia('(max-width: 639px)')
    const onChange = () => { narrow = query.matches }
    query.addEventListener('change', onChange)
    const stop = page.start()
    return () => {
      query.removeEventListener('change', onChange)
      stop()
    }
  })
</script>

<div class="queues-page">
  <PageHeader title="Queues">
    {#snippet status()}
      {#if page.refreshFailed}
        <StaleChip testid="queues-stale" since={page.lastUpdated} onReload={() => page.reload()} />
      {/if}
    {/snippet}
  </PageHeader>

  {#if failedFirstLoad}
    <LoadFailure raw={page.error ?? ''} noun={QUEUES} onReload={() => page.reload()} />
  {:else}
    <!-- No filters over nothing: until a queue exists there is nothing to filter, sort or read a key for. -->
    {#if !page.hasData || page.all.length > 0}
    <div class="filters" role="search" aria-label="Queue filters">
      <Input
        class="filter-input"
        name="filter"
        type="search"
        label="Filter queues by name"
        placeholder="Filter by name..."
        value={page.view.q}
        oninput={(event) => page.setQuery((event.currentTarget as HTMLInputElement).value)}
      />
      {#if narrow}
        <Select
          class="sort-select"
          name="sort"
          label="Sort queues"
          options={sort.options}
          value={sort.value}
          onchange={(event) => page.pickSort((event.currentTarget as HTMLSelectElement).value)}
        />
      {/if}
      <!-- Wide: the key lives in the Mix column header. Phones have cards (no header), so it sits with the filters. -->
      {#if narrow}<MixKey />{/if}
    </div>
    {/if}

    {#if page.hasData && page.all.length === 0}
      <EmptyState icon="queue" title="No queues yet" hint="Queues appear here once jobs are enqueued." />
    {:else if page.hasData && page.shown.length === 0}
      <div class="empty-filtered">
        <EmptyState title={`No queues match "${page.view.q.trim()}"`} hint={`${page.all.length} ${page.all.length === 1 ? 'queue is' : 'queues are'} hidden by this filter.`} />
        <Button variant="secondary" onclick={page.clearFilter}>Clear filter</Button>
      </div>
    {:else}
      <QueuesTable {page} {narrow} />
    {/if}

    {#if page.hasData && page.all.length > 0}
      <!-- Fleet-wide sums (all queues), deliberately NOT the filtered subset: labeled so a
           filtered view can't read as a mismatch. -->
      <div class="totals-footer" aria-label="All-queue totals">
        <span class="totals-label">All queues</span>
        <span title={OPEN_WORK_NOTE}><span class="num" use:deltaFlash={openWork}>{openWork}</span> open work</span>
        <span><span class="num" use:deltaFlash={totals.pending}>{totals.pending}</span> pending</span>
        <span><span class="num" use:deltaFlash={totals.running}>{totals.running}</span> running</span>
        <span><span class="num" class:zero={totals.retrying === 0} use:deltaFlash={totals.retrying}>{totals.retrying}</span> retrying</span>
        <span><span class="num" class:zero={totals.waiting === 0} use:deltaFlash={totals.waiting}>{totals.waiting}</span> waiting</span>
        <span><span class="num" use:deltaFlash={totals.completed}>{totals.completed}</span> completed</span>
        <span><span class="num" class:danger={totals.failed > 0} class:zero={totals.failed === 0} use:deltaFlash={totals.failed}>{totals.failed}</span> failed</span>
        <span title={PAUSED_JOBS_NOTE}><span class="num" class:zero={totals.paused === 0} use:deltaFlash={totals.paused}>{totals.paused}</span> paused jobs</span>
        <span><span class="num" class:zero={totals.cancelled === 0} use:deltaFlash={totals.cancelled}>{totals.cancelled}</span> cancelled</span>
        <span><span class="num total" use:deltaFlash={totals.total}>{totals.total}</span> total</span>
      </div>
      <div class="summary">Showing {page.shown.length} of {page.all.length} queues</div>
    {/if}
  {/if}

  {#if confirm?.kind === 'purge'}
    <ConfirmDialog
      title={`Purge ${confirm.status} jobs`}
      body={`Purge ${confirm.status} jobs from "${confirm.queue.name}"?`}
      blastRadius={`This permanently deletes ${confirm.count} ${confirm.status} jobs from "${confirm.queue.name}". This cannot be undone.`}
      scope={purgeScope(confirm.status, confirm.count)}
      confirmWord={confirm.queue.name}
      confirmLabel={`Purge ${confirm.status}`}
      busy={page.confirmBusy}
      onConfirm={() => void page.confirmNow()}
      onCancel={page.cancelConfirm}
    />
  {:else if confirm?.kind === 'retry'}
    {@const copy = retryConfirmCopy(confirm.queue, confirm.plan)}
    <ConfirmDialog
      title={copy.title}
      body={copy.body}
      scope={copy.scope}
      tone="neutral"
      confirmWord={copy.confirmWord}
      confirmLabel={copy.confirmLabel}
      busy={page.confirmBusy}
      onConfirm={() => void page.confirmNow()}
      onCancel={page.cancelConfirm}
    />
  {/if}
</div>

<style>
  .queues-page {
    display: grid;
    /* One explicit column: a wide child (a table, the timeline) scrolls inside itself instead of stretching the page. */
    grid-template-columns: minmax(0, 1fr);
    gap: var(--sp-4);
    min-width: 0;
  }

  .filters {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--sp-2);
  }

  .filters :global(.filter-input) {
    width: 220px;
  }

  .empty-filtered {
    display: grid;
    justify-items: center;
    gap: var(--sp-3);
  }

  .totals-footer {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--sp-2) var(--sp-4);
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
    letter-spacing: var(--tracking-caps);
    text-transform: uppercase;
  }

  .num {
    display: inline-block;
    min-width: 2ch;
    color: var(--fg-primary);
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
    font-variant-numeric: tabular-nums;
    text-align: right;
  }

  .num.zero {
    color: var(--fg-secondary);
  }

  .num.danger {
    color: var(--sig-danger);
    font-weight: var(--fw-head);
  }

  .num.total {
    font-weight: var(--fw-head);
  }

  .totals-footer :global(.flash) {
    background: var(--accent-ring);
  }

  .summary {
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  @media (max-width: 767px) {
    /* The name filter and the Mix key share one row; the sort select takes the next. */
    .filters :global(.filter-input) {
      flex: 1 1 0;
      width: auto;
      min-width: 0;
    }

    .filters :global(.sort-select) {
      order: 3;
      flex: 1 1 100%;
      width: 100%;
    }

    .filters :global(.filter-input) {
      order: 1;
    }

    .filters :global(.mix-key) {
      order: 2;
    }

    .filters :global(.field) {
      min-height: var(--ctl-touch);
    }
  }
</style>
