<script lang="ts">
  import { emptyFilter, serializeJobsQuery, type JobsFilter } from '../../lib/jobsQuery'
  import { stats } from '../../lib/stores/stats.svelte'
  import type { JobsPageController } from './jobsPage.svelte'

  let { page }: { page: JobsPageController } = $props()

  type Preset = { id: string; label: string; count: number | null; filter: JobsFilter }
  let snapshot = $derived(stats.value)
  // Counts are the status strip's own numbers (lifetime totals from GetStats), so the row
  // never disagrees with the strip; they are omitted until the first stats answer.
  let presets = $derived<Preset[]>([
    { id: 'attention', label: 'Needs attention', count: snapshot ? snapshot.totalFailed : null, filter: { ...emptyFilter(), status: 'attention' } },
    { id: 'stuck', label: 'Stuck pending', count: null, filter: { ...emptyFilter(), status: 'pending', until: '10m' } },
    { id: 'running', label: 'Running', count: snapshot ? snapshot.totalRunning : null, filter: { ...emptyFilter(), status: 'running' } },
    { id: 'all', label: 'All', count: null, filter: { ...emptyFilter(), all: true } },
  ])

  let current = $derived(serializeJobsQuery(page.filter, { page: false }))
  const pressed = (p: Preset) => serializeJobsQuery(p.filter, { page: false }) === current || (p.id === 'all' && current === '')
</script>

<div class="presets" role="group" aria-label="Quick views" data-testid="presets">
  {#each presets as preset (preset.id)}
    <button
      type="button"
      class="ctl preset"
      aria-pressed={pressed(preset)}
      onclick={() => page.update({ ...preset.filter }, 'push')}
    >{preset.label}{#if preset.count !== null}<span class="n">{preset.count}</span>{/if}</button>
  {/each}
</div>

{#if page.defaultNote}
  <div class="notice" role="status" data-testid="default-note">
    {#if page.defaultNote === 'attention'}
      <span>Opened on Needs attention because jobs have failed.</span>
      <button type="button" class="link" onclick={page.clearFilters}>Show all jobs</button>
    {:else}
      <span>Showing all jobs: nothing has failed.</span>
    {/if}
    <button type="button" class="dismiss ctl" aria-label="Dismiss this notice" onclick={page.dismissDefaultNote}><span aria-hidden="true">×</span></button>
  </div>
{/if}

<style>
  .presets {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--sp-2);
  }

  .n {
    margin-left: var(--sp-2);
    font-feature-settings: var(--num);
    opacity: 0.85;
  }

  .notice {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--sp-2) var(--sp-3);
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  .dismiss {
    min-width: 28px;
    min-height: 28px;
    padding: 0;
    justify-content: center;
    border-color: transparent;
    background: transparent;
    color: var(--fg-secondary);
  }

  .link {
    padding: 0;
    border: 0;
    background: transparent;
    color: var(--accent-text);
    font: inherit;
    text-decoration: underline;
    text-underline-offset: 3px;
    cursor: pointer;
  }

  .link:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  @media (max-width: 639px) {
    .dismiss {
      min-height: var(--ctl-touch);
    }

    .dismiss {
      min-width: var(--ctl-touch);
    }

    .link {
      min-height: var(--ctl-touch);
    }
  }
</style>
