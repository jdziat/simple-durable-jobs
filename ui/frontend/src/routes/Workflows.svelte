<script lang="ts">
  import { onMount } from 'svelte'
  import Button from '../lib/components/Button.svelte'
  import EmptyState from '../lib/components/EmptyState.svelte'
  import Input from '../lib/components/Input.svelte'
  import LoadFailure from '../lib/components/LoadFailure.svelte'
  import PageHeader from '../lib/components/PageHeader.svelte'
  import Pager from '../lib/components/Pager.svelte'
  import SegmentedControl from '../lib/components/SegmentedControl.svelte'
  import Select from '../lib/components/Select.svelte'
  import StaleChip from '../lib/components/StaleChip.svelte'
  import { WORKFLOWS } from '../lib/loadError'
  import { loadFailedTitle, setDocumentTitle, titleForPath } from '../lib/pageTitle'
  import { filterOptions, SORT_OPTIONS, type WorkflowSort } from '../lib/workflowsModel'
  import WorkflowCard from './workflows/WorkflowCard.svelte'
  import { createWorkflowsPage } from './workflows/workflowsPage.svelte'

  const DOCS = 'https://jdziat.github.io/simple-durable-jobs/docs/api-reference/workflows/'

  // The route renders; workflows/workflowsPage.svelte.ts decides, lib/workflowsModel.ts holds the rules.
  const page = createWorkflowsPage()

  let failedFirstLoad = $derived(!page.hasData && page.error !== null)
  let rows = $derived(page.rows)
  // Nothing has ever run and nothing is filtered: no tabs, search or pager over nothing.
  let neverAny = $derived(page.hasData && page.total === 0 && page.view.status === '' && page.view.q === '')

  // Both pagers show once there is something to page; the top one is absent (and the bottom one is only the range) on a single page.
  let showPager = $derived(!neverAny && page.total > 0)
  const LIST_ID = 'workflows-list'

  $effect(() => {
    setDocumentTitle(failedFirstLoad ? loadFailedTitle('workflows') : titleForPath('/workflows'))
  })

  onMount(() => page.start())
</script>

<div class="workflows-page">
  <PageHeader title="Workflows">
    {#snippet status()}
      {#if page.refreshFailed}
        <StaleChip testid="workflows-stale" since={page.lastUpdated} onReload={() => page.reload()} />
      {/if}
    {/snippet}
  </PageHeader>

  {#if failedFirstLoad}
    <LoadFailure raw={page.error ?? ''} noun={WORKFLOWS} onReload={() => page.reload()} />
  {:else}
    {#if !neverAny}
    <div class="filters" role="search" aria-label="Workflow filters">
      <SegmentedControl
        label="Filter workflows by root job status"
        options={filterOptions(page.view.status)}
        value={page.view.status}
        onChange={(value) => page.setStatus(value)}
      />
      <Input
        class="filter-input"
        name="search"
        type="search"
        label="Search workflows"
        placeholder="Search this page..."
        value={page.view.q}
        oninput={(event) => page.setQuery((event.currentTarget as HTMLInputElement).value)}
      />
      <Select
        class="filter-select"
        name="sort"
        label="Sort workflows"
        options={SORT_OPTIONS}
        value={page.view.sort}
        onchange={(event) => page.setSort((event.currentTarget as HTMLSelectElement).value as WorkflowSort)}
      />
      {#if page.filtered}
        <Button variant="ghost" class="btn-clear" onclick={page.clearFilters}>Clear filters</Button>
      {/if}
    </div>
    {/if}

    {#snippet pager(position: 'top' | 'bottom')}
      {#if showPager}
        <Pager {position} page={page.view.page} total={page.total} busy={page.loading} quietSingle onGo={page.goToPage} scrollTo={LIST_ID} />
      {/if}
    {/snippet}

    {@render pager('top')}

    <div id={LIST_ID} class="list-anchor">
      {#if page.loading}
        <ul class="workflow-list" aria-busy="true" aria-label="Loading workflows">
          {#each Array.from({ length: 3 }) as _}
            <li class="skeleton-card"></li>
          {/each}
        </ul>
      {:else if rows.length === 0}
        <EmptyState
          icon="workflow"
          link={page.view.status || page.view.q ? undefined : { href: DOCS, label: 'Workflows docs' }}
          title={page.view.status || page.view.q ? 'No workflows match' : 'No workflows yet'}
          hint={page.view.status || page.view.q ? 'Nothing matches the current filter on this page.' : 'A workflow is a job that fans out into child jobs. They are listed here once one runs.'}
        />
      {:else}
        <ul class="workflow-list" aria-label="Workflows">
          {#each rows as row (row.rootId)}
            <WorkflowCard {page} {row} />
          {/each}
        </ul>
      {/if}
    </div>

    {@render pager('bottom')}
  {/if}
</div>

<style>
  .workflows-page {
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

  .workflow-list {
    display: grid;
    gap: var(--sp-3);
    margin: 0;
    padding: 0;
    list-style: none;
  }

  .skeleton-card {
    min-height: 116px;
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--skeleton);
  }

  .list-anchor {
    min-width: 0;
    scroll-margin-top: calc(var(--chrome-h) + var(--sp-4));
  }

  @media (max-width: 767px) {
    .filters :global(.filter-input),
    .filters :global(.filter-select) {
      width: 100%;
    }

    .filters :global(.field) {
      min-height: var(--ctl-touch);
    }

    .filters :global(.segmented-control) {
      display: grid;
      grid-template-columns: repeat(4, minmax(0, 1fr));
      width: 100%;
    }

    .filters :global(.segmented-control button) {
      min-height: var(--ctl-touch);
    }
  }
</style>
