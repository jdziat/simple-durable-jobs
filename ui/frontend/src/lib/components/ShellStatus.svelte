<script lang="ts">
  import { icons } from '../icons'
  import { deriveStatusStrip, formatAge, staleChipText } from '../statusStrip'
  import { error, lastUpdated, stats } from '../stores/stats.svelte'

  let { now }: { now: number } = $props()

  let strip = $derived(deriveStatusStrip(stats.value, now, { error: error.value !== null, lastUpdated: lastUpdated.value }))
</script>

<!-- Nothing at all until stats have loaded, and never "All clear" for data that
     is stale: an empty or out-of-date strip must not read as healthy. -->
{#if strip.state !== 'unavailable'}
  <div class="shell-status" class:stale={strip.state === 'stale'} role="group" aria-label="Status" data-testid="shell-status" data-state={strip.state}>
    {#if strip.state === 'calm'}
      <span class="all-clear">
        <svg viewBox="0 0 24 24" aria-hidden="true"><path d={icons.check} /></svg>
        <span>All clear</span>
      </span>
    {:else if strip.state === 'stale'}
      <!-- ONE compact chip: the page's own banner carries the sentence, and the last-known figures stay
           out of the header, so nothing here can be mistaken for current. -->
      <span
        class="chip stale"
        data-chip="stale"
        data-testid="shell-stale"
        role="status"
        aria-label={strip.staleForMs > 0 ? `Data stale, last update ${formatAge(strip.staleForMs)} ago` : 'Data stale'}
        title={`Last-known: ${strip.chips.map((c) => c.label).join(', ') || 'nothing flagged'}`}
      >
        <svg viewBox="0 0 24 24" aria-hidden="true"><path d={icons.schedule} /></svg>
        <span aria-hidden="true">{staleChipText(strip.staleForMs)}</span>
      </span>
    {:else}
      {#each strip.chips as chip (chip.id)}
        <a class="chip {chip.tone}" href={chip.href} aria-label={chip.name} title={chip.title} data-chip={chip.id}>
          <svg viewBox="0 0 24 24" aria-hidden="true"><path d={chip.tone === 'danger' ? icons.alert : icons.schedule} /></svg>
          {#if chip.short === chip.label}
            <span aria-hidden="true">{chip.label}</span>
          {:else}
            <span class="chip-long" aria-hidden="true">{chip.label}</span>
            <span class="chip-short" aria-hidden="true">{chip.short}</span>
          {/if}
        </a>
      {/each}
    {/if}
  </div>
{/if}

<style>
  .shell-status {
    display: flex;
    align-items: center;
    gap: var(--sp-2);
    min-width: 0;
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
    font-size: var(--fs-label);
  }

  .all-clear {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-1);
    color: var(--fg-secondary);
    white-space: nowrap;
  }

  .chip {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-1);
    height: var(--ctl-sm);
    padding: 0 var(--sp-2);
    border: 1px solid color-mix(in srgb, var(--chip-fg) 55%, transparent);
    border-radius: var(--radius-pill);
    background: var(--chip-bg);
    color: var(--chip-fg);
    font-weight: var(--fw-label);
    text-decoration: none;
    white-space: nowrap;
    transition: background var(--dur-instant) var(--ease), border-color var(--dur-instant) var(--ease);
  }

  .chip.danger {
    --chip-fg: var(--sig-danger);
    --chip-bg: var(--sig-danger-bg);
  }

  .chip.warn {
    --chip-fg: var(--sig-warn);
    --chip-bg: var(--sig-warn-bg);
  }

  /* Last-known data: no tint, dashed edge, secondary text. Not opacity, which
     would sink the text below AA. */
  .chip.stale {
    --chip-fg: var(--fg-secondary);
    --chip-bg: transparent;
    border-style: dashed;
    font-weight: var(--fw-body);
  }

  .chip:hover {
    border-color: var(--chip-fg);
  }

  .chip:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  svg {
    flex: 0 0 var(--icon-sm);
    width: var(--icon-sm);
    height: var(--icon-sm);
    fill: none;
    stroke: currentColor;
    stroke-width: 2;
    stroke-linecap: round;
    stroke-linejoin: round;
  }

  .chip-short {
    display: none;
  }

  /* Narrow: the chips keep their words (short forms), 44px touch targets, and
     wrap to a second line rather than drop a label. The icon goes first. */
  @media (max-width: 767px) {
    .shell-status {
      flex-wrap: wrap;
      gap: var(--sp-1);
    }

    .chip {
      min-height: var(--ctl-touch);
      min-width: var(--ctl-touch);
      padding: 0 var(--sp-2);
      justify-content: center;
    }

    .chip svg {
      display: none;
    }

    .chip-long {
      display: none;
    }

    .chip-short {
      display: inline;
    }

  }

  /* Medium widths: drop the secondary rate chip's words before the app name wraps. */
  @media (min-width: 768px) and (max-width: 1099px) {
    .chip[data-chip='failure-rate'] .chip-long {
      display: none;
    }

    .chip[data-chip='failure-rate'] .chip-short {
      display: inline;
    }
  }
</style>
