<script lang="ts">
  import { absolute } from '../time'

  // "Stale" is a state of the page, not of one request: the last refresh failed, so what is on screen
  // is the last good read. It lives in the header's reserved slot (PageHeader `status`), so it moves nothing.
  let { testid, since, onReload }: { testid: string; since: number; onReload: () => void } = $props()
</script>

<span class="stale-chip" role="status" data-testid={testid}>
  <strong>Stale</strong>
  <span class="when">last good read {absolute(new Date(since))}</span>
  <button type="button" class="stale-retry" onclick={onReload}>Reload</button>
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

  .stale-retry:hover {
    background: var(--bg-sunken);
  }

  .stale-retry:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: -2px;
  }

  @media (max-width: 767px) {
    .when {
      display: none;
    }
  }
</style>
