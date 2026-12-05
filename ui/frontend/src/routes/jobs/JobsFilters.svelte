<script lang="ts">
  import Input from '../../lib/components/Input.svelte'
  import Select from '../../lib/components/Select.svelte'
  import {
    RANGE_PRESETS,
    STATUS_LABELS,
    STATUS_VALUES,
    activeChips,
    fromLocalInput,
    isRelative,
    parseMetaInput,
    toLocalInput,
  } from '../../lib/jobsQuery'
  import type { JobsPageController } from './jobsPage.svelte'
  import JobsViews from './JobsViews.svelte'

  let { page, narrow }: { page: JobsPageController; narrow: boolean } = $props()

  const statusOptions = [
    { value: '', label: 'All statuses' },
    ...STATUS_VALUES.map((value) => ({
      value,
      // The server's failed status includes dead-lettered jobs; say so where the choice is made.
      // Short words in the select (a long one is cut off at 1280); the explanation is the option's tooltip.
      label: value === 'failed' ? 'Failed' : value === 'attention' ? 'Needs attention' : STATUS_LABELS[value],
      title: value === 'failed' ? 'Failed jobs, including dead-lettered ones (the server\'s failed status)' : value === 'attention' ? 'Failed and dead-lettered jobs: everything that needs a person' : undefined,
    })),
  ]

  let filter = $derived(page.filter)
  let chips = $derived(activeChips(filter))
  let panelOpen = $state(false)
  let customOpen = $state(false)

  // The metadata box is free text ("region:us-east team:payments"); the filter only
  // ever holds the pairs that parse, and the box says so when part of it does not.
  let metaDraft = $state('')
  let metaParsed = $derived(parseMetaInput(metaDraft))
  let metaInvalid = $derived(metaParsed.invalid.length > 0)

  $effect(() => {
    // Back/Forward, a view or a chip changed the pairs: show them. Typing leaves the draft alone.
    if (metaParsed.pairs.join(' ') !== filter.meta.join(' ')) metaDraft = filter.meta.join(' ')
  })

  let presetActive = $derived(isRelative(filter.since) && !filter.until && (RANGE_PRESETS as readonly string[]).includes(filter.since) ? filter.since : '')
  let isCustom = $derived(customOpen || !!filter.until || (!!filter.since && !presetActive))
  let anyRange = $derived(!filter.since && !filter.until && !customOpen)

  function typed(patch: Parameters<typeof page.update>[0]) {
    page.update(patch, 'typing')
  }

  function setPreset(value: string) {
    customOpen = false
    page.update({ since: value, until: '' }, 'push')
  }

  function onMeta(event: Event) {
    metaDraft = (event.currentTarget as HTMLInputElement).value
    const { pairs } = parseMetaInput(metaDraft)
    if (pairs.join(' ') !== filter.meta.join(' ')) typed({ meta: pairs })
  }

  let count = $derived(chips.length)

  // "More filters" (wide screens): the secondary filters. It opens on its own when one of them is already
  // active (a deep link, a saved view) so nothing that narrows the list is hidden behind a closed panel.
  let moreCount = $derived([filter.tenant, filter.type].filter(Boolean).length + filter.meta.length + (filter.since || filter.until ? 1 : 0))
  let moreOpen = $state(false)
  $effect(() => { if (moreCount > 0) moreOpen = true })
</script>

{#snippet secondary()}
  <Input
    class="filter-input"
    label="Filter by tenant"
    placeholder="Tenant..."
    value={filter.tenant}
    oninput={(event) => typed({ tenant: (event.currentTarget as HTMLInputElement).value })}
  />
  <Input
    class="filter-input"
    label="Filter by job type"
    placeholder="Type..."
    value={filter.type}
    oninput={(event) => typed({ type: (event.currentTarget as HTMLInputElement).value })}
  />
  <Input
    class="filter-input filter-meta"
    name="meta"
    label="Filter by metadata, key:value"
    placeholder="key:value (e.g. team:payments)"
    invalid={metaInvalid}
    value={metaDraft}
    oninput={onMeta}
  />

  <div class="range" role="group" aria-label="Time range">
    <button type="button" class="seg" aria-pressed={anyRange} onclick={() => setPreset('')}>Any time</button>
    {#each RANGE_PRESETS as preset}
      <button type="button" class="seg" aria-pressed={presetActive === preset} aria-label={`Last ${preset}`} onclick={() => setPreset(preset)}>{preset}</button>
    {/each}
    <button type="button" class="seg" aria-pressed={isCustom} aria-expanded={isCustom} onclick={() => { customOpen = !customOpen }}>Custom</button>
  </div>

  {#if isCustom}
    <div class="custom" role="group" aria-label="Custom time range">
      <label>
        <span>From</span>
        <input
          type="datetime-local"
          aria-label="From (created at or after)"
          value={toLocalInput(filter.since)}
          onchange={(event) => page.update({ since: fromLocalInput(event.currentTarget.value) }, 'push')}
        />
      </label>
      <label>
        <span>To</span>
        <input
          type="datetime-local"
          aria-label="To (created at or before)"
          value={toLocalInput(filter.until)}
          onchange={(event) => page.update({ until: fromLocalInput(event.currentTarget.value) }, 'push')}
        />
      </label>
    </div>
  {/if}
{/snippet}

<div class="filter-head">
  {#if narrow}
    <button
      type="button"
      class="ctl filters-toggle"
      aria-expanded={panelOpen}
      aria-controls="jobs-filter-panel"
      onclick={() => { panelOpen = !panelOpen }}
    >Filters{#if count > 0}<span class="ctl-badge" aria-label={`${count} active`}>{count}</span>{/if}</button>
    <JobsViews {page} />
  {/if}
</div>

{#if !narrow || panelOpen}
  <!-- Wide: search, status and queue stay in the row (beside the presets); everything else sits behind
       "More filters", which shows how many of those are active. Phones keep one Filters panel with all of them. -->
  <div class="filters" id="jobs-filter-panel" role="group" aria-label="Job filters" class:wide={!narrow}>
    <Input
      class="filter-input filter-search"
      name="search"
      type="search"
      label="Search jobs by ID or arguments"
      placeholder="Search jobs"
      title="Search by job ID or arguments"
      value={filter.q}
      oninput={(event) => typed({ q: (event.currentTarget as HTMLInputElement).value })}
    />
    <Select
      class="filter-select"
      label="Filter by status"
      options={statusOptions}
      value={filter.status}
      onchange={(event) => page.update({ status: (event.currentTarget as HTMLSelectElement).value as typeof filter.status }, 'push')}
    />
    <Input
      class="filter-input"
      label="Filter by queue"
      placeholder="Queue..."
      value={filter.queue}
      oninput={(event) => typed({ queue: (event.currentTarget as HTMLInputElement).value })}
    />
    {#if narrow}
      {@render secondary()}
    {:else}
      <button
        type="button"
        class="ctl more-toggle"
        aria-expanded={moreOpen}
        aria-controls="jobs-more-filters"
        onclick={() => { moreOpen = !moreOpen }}
      >More filters{#if moreCount > 0}<span class="ctl-badge" aria-label={`${moreCount} active`}>{moreCount}</span>{/if}</button>
    {/if}

    <!-- Only when something is filtered: a button that clears nothing is noise. -->
    {#if count > 0}
      <button type="button" class="ctl btn-clear" onclick={page.clearFilters}>Clear filters</button>
    {/if}
    {#if !narrow && moreOpen}
      <div class="more-panel" id="jobs-more-filters" role="group" aria-label="More filters">
        {@render secondary()}
      </div>
    {/if}
    {#if metaInvalid}
      <p class="hint" role="status">Metadata filters are key:value pairs, e.g. region:us-east. Ignored: {metaParsed.invalid.join(', ')}</p>
    {/if}
  </div>
{/if}

<style>
  .filter-head {
    position: relative;
    display: flex;
    gap: var(--sp-2);
    align-items: center;
  }

  .filter-head:empty {
    display: none;
  }

.custom input:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 1px;
  }

  /* The segmented control clips overflow, so its ring sits inside the segment. */
  .seg:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: -3px;
  }

  .filters {
    display: flex;
    flex-wrap: wrap;
    gap: var(--sp-2);
    align-items: center;
  }

  /* Wide: the controls join the preset row (Jobs.svelte's .control-row) instead of forming a second block. */
  .filters.wide {
    display: contents;
  }

  .filters.wide .hint {
    order: 20;
  }

  .filters :global(.filter-input) {
    width: 168px;
  }

  .filters :global(.filter-search) {
    width: 240px;
  }

  /* Wide: presets + search + status + queue fit ONE row at 1280 (the open status word is long, so it is ellipsised). */
  @media (min-width: 640px) {
    .filters.wide :global(.filter-search) {
      width: 150px;
    }

    .filters.wide :global(.filter-select) {
      width: 190px;
    }

    .filters.wide :global(.filter-input:not(.filter-search):not(.filter-meta)) {
      width: 120px;
    }
  }

  .filters :global(.filter-meta) {
    width: 260px;
  }

  .range {
    display: inline-flex;
    border: 1px solid var(--input-border);
    border-radius: var(--radius-input);
    background: var(--input-bg);
    overflow: hidden;
  }

  .seg {
    min-height: calc(var(--ctl-md) - 2px);
    padding: 0 var(--sp-3);
    border: 0;
    border-right: var(--border);
    background: transparent;
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    cursor: pointer;
  }

  .seg:last-child {
    border-right: 0;
  }

  .seg:hover {
    background: var(--bg-sunken);
    color: var(--fg-primary);
  }

  /* Selected is a tint with an inset edge, never the solid primary-action blue (see .ctl[aria-pressed] in app.css). */
  .seg[aria-pressed='true'] {
    background: color-mix(in srgb, var(--accent) 16%, var(--bg-raised));
    box-shadow: inset 0 0 0 1px var(--accent);
    color: var(--fg-primary);
    font-weight: var(--fw-head);
  }

  .more-panel {
    display: flex;
    flex: 1 0 100%;
    order: 10;
    flex-wrap: wrap;
    gap: var(--sp-2);
    align-items: center;
    padding-top: var(--sp-2);
    border-top: var(--border);
  }

  .custom {
    display: flex;
    flex-wrap: wrap;
    gap: var(--sp-2);
  }

  .custom label {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-2);
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  .custom input {
    min-height: var(--ctl-md);
    padding: 0 var(--sp-2);
    border: 1px solid var(--input-border);
    border-radius: var(--radius-input);
    background: var(--input-bg);
    color: var(--text);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    color-scheme: inherit;
  }

  .hint {
    flex-basis: 100%;
    margin: 0;
    color: var(--sig-warn);
    font-size: var(--fs-label);
  }

  @media (max-width: 639px) {
    .filters {
      display: grid;
      grid-template-columns: minmax(0, 1fr);
      padding: var(--sp-3);
      border: var(--border);
      border-radius: var(--radius-panel);
      background: var(--bg-raised);
    }

    .filters :global(.filter-input),
    .filters :global(.filter-search),
    .filters :global(.filter-meta),
    .filters :global(.filter-select) {
      width: 100%;
    }

    .range {
      display: flex;
      width: 100%;
    }

    .seg {
      flex: 1;
      min-height: var(--ctl-touch);
      padding: 0 var(--sp-1);
    }
  }
</style>
