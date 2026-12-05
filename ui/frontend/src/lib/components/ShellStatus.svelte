<script lang="ts">
  import { onMount } from 'svelte'
  import { icons } from '../icons'
  import { deriveStatusStrip, formatAge, staleChipText } from '../statusStrip'
  import { error, lastUpdated, stats } from '../stores/stats.svelte'

  let { now }: { now: number } = $props()

  let strip = $derived(deriveStatusStrip(stats.value, now, { error: error.value !== null, lastUpdated: lastUpdated.value }))

  // Under 640px the app bar is ONE row (the strip shares it with the wordmark and the controls): two or more
  // problem chips collapse into a single summary chip that opens the details. It keeps words ("7 failed +2"),
  // and the list it opens is the same chips, each a 44px link.
  let narrow = $state(false)
  let open = $state(false)
  let wrap = $state<HTMLElement>()
  onMount(() => {
    const mq = window.matchMedia('(max-width: 639px)')
    const sync = () => { narrow = mq.matches; if (!mq.matches) open = false }
    sync()
    mq.addEventListener('change', sync)
    const away = (event: PointerEvent) => { if (open && event.target instanceof Node && !wrap?.contains(event.target)) open = false }
    const esc = (event: KeyboardEvent) => { if (open && event.key === 'Escape') { open = false; wrap?.querySelector<HTMLElement>('.summary')?.focus() } }
    window.addEventListener('pointerdown', away)
    window.addEventListener('keydown', esc)
    return () => { mq.removeEventListener('change', sync); window.removeEventListener('pointerdown', away); window.removeEventListener('keydown', esc) }
  })
  let summarised = $derived(narrow && strip.state === 'attention' && strip.chips.length > 1)
  let summaryTone = $derived(strip.chips.some((c) => c.tone === 'danger') ? 'danger' : 'warn')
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
    {:else if summarised}
      <div class="summary-wrap" bind:this={wrap}>
        <button
          type="button"
          class="chip summary {summaryTone}"
          aria-expanded={open}
          aria-controls="shell-status-details"
          aria-label={`${strip.chips.length} status alerts: ${strip.chips.map((c) => c.label).join(', ')}. ${open ? 'Hide' : 'Show'} details`}
          data-testid="shell-summary"
          onclick={() => { open = !open }}
        >
          <span aria-hidden="true">{strip.chips[0].short}</span>
          <span class="more" aria-hidden="true">+{strip.chips.length - 1}</span>
        </button>
        {#if open}
          <div class="details" id="shell-status-details" role="group" aria-label="Status details" data-testid="shell-details">
            {#each strip.chips as chip (chip.id)}
              <a class="chip {chip.tone}" href={chip.href} aria-label={chip.name} title={chip.title} data-chip={chip.id} onclick={() => { open = false }}>
                <svg viewBox="0 0 24 24" aria-hidden="true"><path d={chip.tone === 'danger' ? icons.alert : icons.schedule} /></svg>
                <span aria-hidden="true">{chip.short}</span>
              </a>
            {/each}
          </div>
        {/if}
      </div>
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

  button.chip {
    font: inherit;
    cursor: pointer;
  }

  .summary .more {
    padding-left: var(--sp-1);
    border-left: 1px solid color-mix(in srgb, var(--chip-fg) 55%, transparent);
  }

  .summary-wrap {
    position: relative;
  }

  /* The details open under the bar, full width, one 44px link per chip. */
  .details {
    position: fixed;
    top: calc(var(--chrome-h) - var(--sp-2));
    left: var(--sp-3);
    right: var(--sp-3);
    z-index: 40;
    display: grid;
    gap: var(--sp-2);
    padding: var(--sp-3);
    border: var(--border-strong);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    box-shadow: var(--shadow-2);
  }

  .details .chip {
    justify-content: flex-start;
  }

  .details .chip svg {
    display: inline;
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

  /* Bar widths: the strip sits between the heartbeat and the controls and gets what they leave. It is a size
     container, so what it shows follows the room it was actually given, not the viewport: the long wording while
     it has room for three of them, the short wording below that, and when even the short chips do not fit the
     rate chip (the least urgent: the same figures are on the Dashboard) steps out WHOLE. A chip is never sliced.
     Phones (below 768px) are one row with a summary chip (see ShellStatus.svelte's script). */
  @media (min-width: 768px) {
    .shell-status {
      flex: 1 1 0;
      justify-content: flex-start;
      container-type: inline-size;
      container-name: strip;
    }

    @container strip (max-width: 599px) {
      .chip-long {
        display: none;
      }

      .chip-short {
        display: inline;
      }
    }

    @container strip (max-width: 439px) {
      .chip[data-chip='failure-rate'] {
        display: none;
      }
    }

    @container strip (max-width: 519px) {
      .shell-status:has([data-chip='no-workers']) .chip[data-chip='failure-rate'] {
        display: none;
      }
    }
  }
</style>
