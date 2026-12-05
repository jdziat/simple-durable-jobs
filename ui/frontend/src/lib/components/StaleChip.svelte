<script lang="ts">
  import { absolute, clockHm } from '../time'

  // "Stale" is a state of the page, not of one request: the last refresh failed, so what is on screen
  // is the last good read. It lives in the header's reserved slot (PageHeader `status`), so it moves nothing.
  let { testid, since, onReload }: { testid: string; since: number; onReload: () => unknown } = $props()

  // Disabled and "Reloading…" until the read settles, so a second click cannot start a second read.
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
</script>

<span class="stale-chip" role="status" data-testid={testid}>
  <strong>Stale</strong>
  <!-- The time of the last good read stays at every width: seconds and zone when there is room, HH:MM on a phone. -->
  <span class="when when-long">last good read {absolute(new Date(since))}</span>
  <span class="when when-short">last good {clockHm(new Date(since))}</span>
  <button type="button" class="stale-retry" disabled={busy} aria-busy={busy} onclick={() => void reload()}>{busy ? 'Reloading…' : 'Reload'}</button>
</span>

<style>
  .stale-chip {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-3);
    min-width: 0;
    height: var(--sp-12);
    padding: 0 0 0 var(--sp-4);
    border: 2px solid var(--sig-warn);
    border-radius: var(--radius-input);
    background: color-mix(in srgb, var(--sig-warn) 12%, var(--bg-base));
    color: var(--fg-primary);
    font-size: var(--fs-label);
    white-space: nowrap;
  }

  .when {
    overflow: hidden;
    color: var(--fg-secondary);
    text-overflow: ellipsis;
  }

  .stale-retry {
    align-self: stretch;
    min-height: var(--ctl-touch);
    padding: 0 var(--sp-4);
    border: 0;
    border-left: var(--border-strong);
    background: var(--bg-raised);
    color: var(--fg-primary);
    font: inherit;
    font-weight: var(--fw-label);
    cursor: pointer;
  }

  .stale-retry:disabled {
    cursor: progress;
    opacity: var(--opacity-disabled);
  }

  .stale-retry:hover:not(:disabled) {
    background: var(--bg-sunken);
  }

  .stale-retry:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: -2px;
  }

  .when-short {
    display: none;
  }

  @media (max-width: 767px) {
    .when-long {
      display: none;
    }

    .when-short {
      display: inline;
    }
  }
</style>
