<script lang="ts">
  import { deltaFlash } from '../../lib/actions/deltaFlash'
  import { icons } from '../../lib/icons'
  import { formatAge } from '../../lib/statusStrip'
  import type { DashboardPage } from './dashboardPage.svelte'

  let { page, onReload }: { page: DashboardPage; onReload: () => unknown } = $props()

  // Disabled and "Reloading…" while the read is in flight.
  let busy = $state(false)
  async function reload() {
    if (busy) return
    busy = true
    try {
      await onReload()
    } finally {
      busy = false
    }
  }

  let verdict = $derived(page.verdict)
  let stale = $derived(verdict.state === 'stale')
</script>

<!-- The page's answer to "is anything wrong": one state word, then the five figures that decide it.
     Tones come from the status strip's own chips (dashboardModel.deriveVerdict), never a second threshold. -->
<section class="verdict" data-testid="verdict" data-state={verdict.state} aria-label="Status verdict">
  <div class="headline" class:attention={verdict.state === 'attention'} class:stale>
    <svg viewBox="0 0 24 24" aria-hidden="true"><path d={verdict.state === 'calm' ? icons.check : verdict.state === 'stale' ? icons.schedule : icons.alert} /></svg>
    <strong class="state-word">{verdict.headline}</strong>
    {#if stale}
      <span class="since">last update {verdict.staleForMs > 0 ? `${formatAge(verdict.staleForMs)} ago` : 'unknown'}</span>
      <button type="button" class="reload" disabled={busy} aria-busy={busy} onclick={() => void reload()}>{busy ? 'Reloading…' : 'Reload'}</button>
    {/if}
  </div>

  <div class="ops-row" aria-label="Operational numbers">
    {#each verdict.cells as cell (cell.id)}
      <a
        class="ops-cell"
        class:quiet={cell.quiet}
        class:stale
        data-tone={cell.tone}
        data-cell={cell.id}
        href={cell.href}
        aria-label={cell.name}
        title={cell.title}
      >
        <span class="ops-label">{cell.label}</span>
        <strong class:danger={cell.tone === 'danger'} class:warn={cell.tone === 'warn'} use:deltaFlash={cell.value}>{cell.value}</strong>
      </a>
    {/each}
  </div>
</section>

<style>
  .verdict {
    display: grid;
    gap: var(--sp-3);
    min-width: 0;
  }

  .headline {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--sp-2) var(--sp-3);
    min-height: var(--ctl-md);
    color: var(--fg-secondary);
    font-size: var(--fs-emph);
  }

  .headline svg {
    width: var(--icon-md);
    height: var(--icon-md);
    flex: none;
    fill: none;
    stroke: currentColor;
    stroke-width: 2;
    stroke-linecap: round;
    stroke-linejoin: round;
  }

  .state-word {
    color: var(--fg-primary);
    font-size: var(--fs-section);
    font-weight: var(--fw-head);
  }

  .headline.attention svg {
    color: var(--sig-danger);
  }

  .headline.stale svg {
    color: var(--sig-warn);
  }

  .since {
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
  }

  .reload {
    min-height: var(--ctl-sm);
    padding: 0 var(--sp-3);
    border: var(--border-strong);
    border-radius: var(--radius-input);
    background: var(--bg-raised);
    color: var(--fg-primary);
    font: inherit;
    font-size: var(--fs-label);
    font-weight: var(--fw-label);
    cursor: pointer;
  }

  .reload:disabled {
    cursor: progress;
    opacity: var(--opacity-disabled);
  }

  .reload:hover:not(:disabled) {
    background: var(--bg-sunken);
  }

  .reload:focus-visible,
  .ops-cell:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  .ops-row {
    display: grid;
    /* One track per cell, so no cell is orphaned on its own row (gate-caught once). */
    grid-template-columns: repeat(5, minmax(0, 1fr));
    gap: var(--sp-3);
  }

  .ops-cell {
    display: grid;
    align-content: space-between;
    gap: var(--sp-2);
    min-width: 0;
    min-height: 72px;
    padding: var(--sp-3) var(--sp-4);
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    color: var(--fg-primary);
    text-decoration: none;
    box-shadow: inset 0 1px 0 var(--inset-sheen);
    transition: border-color var(--dur-quick) var(--ease), background var(--dur-quick) var(--ease);
  }

  .ops-cell:hover {
    border-color: var(--hairline-strong);
    background: var(--bg-sunken);
  }

  /* A cell the strip would flag carries a tinted border, so the eye lands on the figures that are off. */
  .ops-cell[data-tone='danger'] {
    border-color: var(--sig-danger);
    background: linear-gradient(0deg, var(--sig-danger-bg), var(--sig-danger-bg)), var(--bg-raised);
  }

  .ops-cell[data-tone='warn'] {
    border-color: var(--sig-warn);
    background: linear-gradient(0deg, var(--sig-warn-bg), var(--sig-warn-bg)), var(--bg-raised);
  }

  /* Last-known figures: present, but visibly not current. */
  .ops-cell.stale {
    border-style: dashed;
    opacity: 0.78;
  }

  .ops-label {
    color: var(--fg-secondary);
    font-size: var(--fs-micro);
    letter-spacing: var(--tracking-caps);
    text-transform: uppercase;
  }

  .ops-cell strong {
    min-width: 0;
    overflow: hidden;
    color: var(--fg-primary);
    font-family: var(--font-mono);
    font-size: var(--fs-hero);
    font-feature-settings: var(--num);
    font-weight: var(--fw-hero);
    line-height: 1;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  /* A real zero or an absent figure steps back so a count that matters stands out: a smaller figure in the
     quiet text colour, and the card gives up its raised fill. A calm page is a row of quiet outlines. */
  .ops-cell.quiet {
    background: transparent;
    box-shadow: none;
  }

  .ops-cell.quiet strong {
    color: var(--fg-secondary);
    font-size: var(--fs-section);
    font-weight: var(--fw-body);
  }

  /* Specificity must beat the base rules above, or the tint silently never renders. */
  .ops-cell strong.danger {
    color: var(--sig-danger);
  }

  .ops-cell strong.warn {
    color: var(--sig-warn);
  }

  .ops-cell strong:global(.flash) {
    background: var(--sig-info-bg);
    color: var(--accent);
  }

  @media (max-width: 1180px) {
    .ops-row {
      grid-template-columns: repeat(3, minmax(0, 1fr));
    }
  }

  /* 375: two across, the odd fifth takes the full row; every cell is a 44px+ target. */
  @media (max-width: 639px) {
    .ops-row {
      grid-template-columns: repeat(2, minmax(0, 1fr));
      gap: var(--sp-2);
    }

    .ops-cell:last-child:nth-child(odd) {
      grid-column: 1 / -1;
    }

    .ops-cell {
      min-height: 64px;
      padding: var(--sp-2) var(--sp-3);
    }

    .reload {
      min-height: var(--ctl-touch);
    }
  }
</style>
