<script lang="ts">
  import { activeChips } from '../../lib/jobsQuery'
  import { activePreset } from './presets'
  import type { JobsPageController } from './jobsPage.svelte'

  let { page, narrow }: { page: JobsPageController; narrow: boolean } = $props()
  // With the filter panel collapsed (phones) every active filter needs a chip. On wider screens
  // each control already shows its own value, so a chip is only for what no control spells out:
  // a "stuck older than" bound or a custom date.
  const PRESETS = ['15m', '1h', '24h', '7d']
  // all=1 is a deliberate "no status filter": say so, so it is never mistaken for the default view.
  let everyChip = $derived(activeChips(page.filter))
  // "Showing all jobs" only when nothing narrows them: beside a search or filter chip it would be false.
  let showingAll = $derived(page.filter.all && !page.filter.status && everyChip.length === 0)
  // While the Needs attention default is untouched, the status select and the notice are its one
  // control: no second status chip on a phone.
  let untouchedDefault = $derived(page.defaultNote === 'attention' && page.filter.status === 'attention')
  let preset = $derived(activePreset(page.filter))
  let shownByPreset = $derived(preset !== null && preset !== 'all')
  let chips = $derived(
    everyChip.filter((c) => {
      if (c.id === 'status' && untouchedDefault) return false
      // The preset row already shows this exact filter pressed: a chip that repeats it is noise.
      if (shownByPreset && (c.id === 'status' || (preset === 'stuck' && c.id === 'until'))) return false
      return narrow || c.id === 'until' || (c.id === 'since' && !PRESETS.includes(page.filter.since))
    }),
  )
</script>

{#if chips.length > 0 || showingAll}
  <div class="chip-bar" role="group" aria-label="Active filters">
    {#if showingAll}<span class="crumb" data-testid="all-crumb">Showing all jobs</span>{/if}
    {#each chips as chip (chip.id)}
      <button type="button" class="filter-chip" aria-label={`Remove filter ${chip.label}`} onclick={() => page.update(chip.clear, 'push')}>
        <span>{chip.label}</span>
        <span class="x" aria-hidden="true">×</span>
      </button>
    {/each}
  </div>
{/if}

<style>
  .chip-bar {
    display: flex;
    flex-wrap: wrap;
    gap: var(--sp-2);
  }

  .crumb {
    display: inline-flex;
    align-items: center;
    min-height: 28px;
    padding: 0 var(--sp-2);
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
  }

  .filter-chip {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-2);
    min-height: 28px;
    max-width: 100%;
    padding: 0 var(--sp-2);
    border: var(--border);
    border-radius: var(--radius-chip);
    background: var(--bg-raised);
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    cursor: pointer;
  }

  .filter-chip span:first-child {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .filter-chip:hover {
    border-color: var(--hairline-strong);
    color: var(--fg-primary);
  }

  .filter-chip:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 1px;
  }

  @media (max-width: 639px) {
    .filter-chip {
      min-height: var(--ctl-touch);
    }
  }
</style>
