<script lang="ts">
  import { onMount } from 'svelte'
  import Button from '../lib/components/Button.svelte'
  import EmptyState from '../lib/components/EmptyState.svelte'
  import Input from '../lib/components/Input.svelte'
  import LoadFailure from '../lib/components/LoadFailure.svelte'
  import PageHeader from '../lib/components/PageHeader.svelte'
  import Select from '../lib/components/Select.svelte'
  import StaleChip from '../lib/components/StaleChip.svelte'
  import { SCHEDULES } from '../lib/loadError'
  import { loadFailedTitle, setDocumentTitle, titleForPath } from '../lib/pageTitle'
  import { sortSelect, type ScheduleSortKey } from '../lib/scheduledModel'
  import ScheduledTable from './scheduled/ScheduledTable.svelte'
  import { createScheduledPage } from './scheduled/scheduledPage.svelte'

  const DOCS = 'https://jdziat.github.io/simple-durable-jobs/docs/api-reference/scheduling/'

  // The route renders; scheduled/scheduledPage.svelte.ts decides, lib/scheduledModel.ts holds the rules.
  const page = createScheduledPage()

  let narrow = $state(window.matchMedia('(max-width: 639px)').matches)
  let failedFirstLoad = $derived(!page.hasData && page.error !== null)

  const healthOptions = [
    { value: '', label: 'All schedules' },
    { value: 'attention', label: 'Needs attention' },
  ]
  // One Select on a phone (no column headers there): key and direction together, and always able to show the applied sort.
  let sort = $derived(sortSelect(page.view))

  $effect(() => {
    setDocumentTitle(failedFirstLoad ? loadFailedTitle('schedules') : titleForPath('/scheduled'))
  })

  // Every tick: has a next-run boundary passed? Then ask once, instead of waiting out the poll.
  $effect(() => {
    page.now
    page.tickDue()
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

<div class="scheduled-page">
  <PageHeader title="Scheduled">
    {#snippet status()}
      {#if page.refreshFailed}
        <StaleChip testid="scheduled-stale" since={page.lastUpdated} onReload={() => page.reload()} />
      {/if}
    {/snippet}
  </PageHeader>

  {#if failedFirstLoad}
    <LoadFailure raw={page.error ?? ''} noun={SCHEDULES} onReload={() => page.reload()} />
  {:else}
    <!-- No filters over nothing: with no schedules at all (and no filter set) there is nothing to narrow. -->
    {#if !page.hasData || page.all.length > 0 || page.filtered}
    <div class="filters" role="search" aria-label="Scheduled job filters">
      <Input
        class="filter-input"
        name="name"
        type="search"
        label="Filter scheduled jobs by name"
        placeholder="Filter by name..."
        value={page.view.name}
        oninput={(event) => page.setText('name', (event.currentTarget as HTMLInputElement).value)}
      />
      <Input
        class="filter-input"
        name="queue"
        type="search"
        label="Filter scheduled jobs by queue"
        placeholder="Filter by queue..."
        value={page.view.queue}
        oninput={(event) => page.setText('queue', (event.currentTarget as HTMLInputElement).value)}
      />
      <Select
        class="filter-select"
        name="health"
        label="Filter scheduled jobs by health"
        options={healthOptions}
        value={page.view.health}
        onchange={(event) => page.setHealth((event.currentTarget as HTMLSelectElement).value === 'attention' ? 'attention' : '')}
      />
      {#if narrow}
        <Select
          class="filter-select"
          name="sort"
          label="Sort scheduled jobs"
          options={sort.options}
          value={sort.value}
          onchange={(event) => {
            const [key, dir] = (event.currentTarget as HTMLSelectElement).value.split(':')
            page.pickSort(key as ScheduleSortKey, dir === 'desc' ? 'desc' : 'asc')
          }}
        />
      {/if}
    </div>
    {/if}

    {#if page.hasData && page.all.length === 0 && !page.filtered}
      <EmptyState
        icon="schedule"
        title="No scheduled jobs"
        hint="Register recurring work in your application and it is listed here."
        code="queue.Schedule()"
        link={{ href: DOCS, label: 'Scheduling docs' }}
      />
    {:else if page.hasData && page.shown.length === 0}
      <div class="empty-filtered">
        <EmptyState title="No scheduled jobs match" hint="Adjust the name, queue or health filter." />
        <Button variant="secondary" onclick={page.clearFilters}>Clear filters</Button>
      </div>
    {:else}
      <ScheduledTable {page} {narrow} />
    {/if}

    {#if page.hasData && page.all.length > 0}
      <div class="summary">Showing {page.shown.length} of {page.all.length} scheduled jobs</div>
    {/if}
  {/if}
</div>

<style>
  .scheduled-page {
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
    width: 200px;
  }

  .empty-filtered {
    display: grid;
    justify-items: center;
    gap: var(--sp-3);
  }

  .summary {
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  @media (max-width: 767px) {
    .filters :global(.filter-input),
    .filters :global(.filter-select) {
      width: 100%;
    }

    .filters :global(.field) {
      min-height: var(--ctl-touch);
    }
  }
</style>
