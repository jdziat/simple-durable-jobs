<script lang="ts">
  import Button from '../../lib/components/Button.svelte'
  import EmptyState from '../../lib/components/EmptyState.svelte'
  import { ageRuleFor } from '../../lib/ageHeat'
  import type { JobsSortKey } from '../../lib/jobsQuery'
  import type { JobsPageController } from './jobsPage.svelte'
  import { friendlyError } from '../../lib/loadError'
  import JobCard from './JobCard.svelte'
  import JobRow from './JobRow.svelte'

  let { page, narrow }: { page: JobsPageController; narrow: boolean } = $props()

  type Col = { label: string; sort?: JobsSortKey; align?: 'right'; cls?: string; title?: string }
  const columns: Col[] = [
    { label: 'Job', sort: 'type', cls: 'job' },
    { label: 'Queue', sort: 'queue' },
    { label: 'Status', sort: 'status' },
    { label: 'Attempts', sort: 'attempt', align: 'right' },
    // Duration is computed (no single DB column), so it cannot be sorted server-side.
    { label: 'Duration', align: 'right' },
    // Age is coloured by status: the thresholds are said here, once, instead of in a side popover.
    { label: 'Age', sort: 'createdAt', title: `Age sorts by created time. Pending: ${ageRuleFor('pending').note} Running: ${ageRuleFor('running').note} Finished jobs are not coloured.` },
  ]

  let filter = $derived(page.filter)
  let friendly = $derived(friendlyError(page.error))
  let filtered = $derived(
    !!(filter.status || filter.queue || filter.type || filter.q || filter.tenant || filter.since || filter.until || filter.meta.length),
  )
  let selectAll = $state<HTMLInputElement>()

  $effect(() => {
    if (selectAll) selectAll.indeterminate = page.pageState === 'some'
  })

  function ariaSort(key?: JobsSortKey): 'ascending' | 'descending' | 'none' | undefined {
    if (!key) return undefined
    if (filter.sort !== key) return 'none'
    return filter.dir === 'asc' ? 'ascending' : 'descending'
  }

  function caret(key: JobsSortKey): string {
    return filter.sort === key ? (filter.dir === 'asc' ? '↑' : '↓') : '↕'
  }
</script>

{#if page.loading && narrow}
  <ul class="cards" aria-busy="true" aria-label="Loading jobs">
    {#each Array.from({ length: 4 }) as _}
      <li class="card-skeleton"><span class="skeleton" style="width:60%"></span><span class="skeleton" style="width:40%"></span></li>
    {/each}
  </ul>
{:else if !page.loading && page.jobs.length === 0}
  {#if page.error && !page.hasData}
    <div class="empty-error" role="group" aria-label="Jobs could not be loaded">
      <EmptyState icon="alert" title="Could not load jobs" hint={friendly.summary} />
      {#if friendly.detail}
        <details class="detail"><summary>Details</summary><code>{friendly.detail}</code></details>
      {/if}
      <Button variant="secondary" onclick={() => void page.reload()}>Try again</Button>
    </div>
  {:else if filtered}
    <div class="empty-filtered">
      <EmptyState title="No jobs match these filters" hint="Nothing matches. Clear a filter, widen the time range, or pick a quick view above." />
      <Button variant="secondary" class="btn-clear-empty" onclick={page.clearFilters}>Clear all filters</Button>
    </div>
  {:else}
    <EmptyState title="No jobs yet" hint="Jobs appear here as soon as something is enqueued." />
  {/if}
{:else if narrow}
  <ul class="cards jobs-cards" aria-label="Jobs">
    {#each page.jobs as job (job.id)}
      <JobCard
        {job}
        selected={page.selected.has(job.id)}
        onToggle={page.toggleRow}
        onOpen={page.openJob}
        onAction={page.act}
      />
    {/each}
  </ul>
{:else}
  <div class="table-scroll">
    <table class="data-table jobs-table" aria-label="Jobs" aria-rowcount={page.total}>
      <caption class="visually-hidden">Jobs, {page.total} matching. Sortable columns sort the full result set (Duration is computed and not sortable).</caption>
      <thead>
        <tr>
          <th class="sel" scope="col">
            <label class="hit">
              <input
                bind:this={selectAll}
                type="checkbox"
                checked={page.pageState === 'all'}
                aria-label="Select all jobs on this page"
                onclick={() => page.togglePage()}
              />
            </label>
          </th>
          {#each columns as column}
            <th
              scope="col"
              class:right={column.align === 'right'}
              class={column.cls}
              title={column.title}
              aria-sort={ariaSort(column.sort)}
            >
              {#if column.sort}
                {@const key = column.sort}
                <button type="button" class="sort" onclick={() => page.sortBy(key)}>
                  <span>{column.label}</span>
                  <span class="sort-caret" aria-hidden="true">{caret(key)}</span>
                </button>
              {:else}
                {column.label}
              {/if}
            </th>
          {/each}
          <th scope="col" class="right">Actions</th>
        </tr>
      </thead>
      <tbody>
        {#if page.loading}
          {#each Array.from({ length: 6 }) as _, i}
            <tr class="skeleton-row">
              {#each Array.from({ length: columns.length + 2 }) as __, c}
                <td><span class="skeleton" style={`width:${c === 1 ? '70%' : i % 2 === 0 ? '60%' : '38%'}`}></span></td>
              {/each}
            </tr>
          {/each}
        {:else}
          {#each page.jobs as job (job.id)}
            <JobRow
              {job}
              selected={page.selected.has(job.id)}
              flashing={page.transitionIds.has(job.id)}
              onToggle={page.toggleRow}
              onOpen={page.openJob}
              onAction={page.act}
            />
          {/each}
        {/if}
      </tbody>
    </table>
  </div>
{/if}

<style>
  .table-scroll {
    /* A containing block for the absolutely positioned visually-hidden labels inside the rows: without one they sit
       at the table's far edge, outside this scroll box, and widen the whole page (110px at 768px). */
    position: relative;
    overflow-x: auto;
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    box-shadow: inset 0 1px 0 var(--inset-sheen);
  }

  .data-table {
    width: 100%;
    border-collapse: collapse;
    color: var(--fg-primary);
    font-size: var(--fs-body);
  }

  thead {
    background: var(--bg-raised);
  }

  th {
    height: 36px;
    padding: 0 var(--sp-3);
    border-bottom: var(--border);
    color: var(--fg-secondary);
    font-size: var(--fs-micro);
    font-weight: var(--fw-label);
    letter-spacing: 0.06em;
    text-align: left;
    text-transform: uppercase;
    white-space: nowrap;
  }

  th.right {
    text-align: right;
  }

  th.job {
    width: 100%;
    min-width: 200px;
  }

  th.sel {
    width: 36px;
    padding-right: 0;
  }

  .hit {
    display: flex;
    align-items: center;
    justify-content: center;
    width: var(--ctl-sm);
    height: var(--ctl-sm);
    margin-left: calc(var(--sp-2) * -1);
    cursor: pointer;
  }

  input[type='checkbox'] {
    width: 16px;
    height: 16px;
    margin: 0;
    accent-color: var(--accent);
    cursor: pointer;
  }

  input[type='checkbox']:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  /* >= 24px hit area (WCAG 2.5.8), 28px here to match the row controls. */
  .sort {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-1);
    min-height: var(--ctl-sm);
    padding: 0 var(--sp-1);
    margin: 0 calc(var(--sp-1) * -1);
    border: 0;
    border-radius: var(--radius-input);
    background: transparent;
    color: inherit;
    font: inherit;
    letter-spacing: inherit;
    text-transform: inherit;
    cursor: pointer;
  }

  .sort:hover {
    color: var(--fg-primary);
  }

  .sort:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 1px;
  }

  .sort-caret {
    font-family: var(--font-mono);
  }

  .skeleton-row td {
    height: calc(var(--row-h) * 2);
    padding: 0 var(--sp-3);
    border-bottom: var(--border);
  }

  .skeleton {
    display: inline-block;
    height: 10px;
    border-radius: var(--radius-chip);
    background: linear-gradient(90deg, var(--bg-sunken), var(--hairline), var(--bg-sunken));
    animation: shimmer var(--dur-sweep) var(--ease) infinite alternate;
  }

  .cards {
    display: grid;
    gap: var(--sp-2);
    margin: 0;
    padding: 0;
    list-style: none;
  }

  .card-skeleton {
    display: grid;
    gap: var(--sp-2);
    padding: var(--sp-4) var(--sp-3);
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
  }

  .detail {
    max-width: min(520px, 100%);
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  .detail summary {
    min-height: 24px;
    cursor: pointer;
  }

  .detail code {
    display: block;
    margin-top: var(--sp-1);
    overflow-wrap: anywhere;
    font-family: var(--font-mono);
  }

  .empty-error,
  .empty-filtered {
    display: grid;
    justify-items: center;
    gap: var(--sp-3);
  }

  @keyframes shimmer {
    from { opacity: 0.45; }
    to { opacity: 1; }
  }
</style>
