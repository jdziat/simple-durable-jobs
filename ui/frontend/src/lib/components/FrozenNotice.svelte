<script lang="ts">
  import { absolute } from '../time'
  import { liveEvents } from '../stores/liveEvents.svelte'
</script>

<!-- Shown on every route while the reader has frozen live updates, so a list that
     has stopped moving is never mistaken for a quiet system. -->
{#if liveEvents.paused}
  <div class="frozen-notice" role="status" data-testid="frozen-notice">
    <span class="frozen-text">
      <strong>Frozen at {absolute(liveEvents.pausedAt)}</strong>
      <span class="frozen-detail">Lists are not refreshing; the status bar still is.</span>
    </span>
    <button class="frozen-resume" type="button" onclick={() => liveEvents.setPaused(false)}>Resume</button>
  </div>
{/if}

<style>
  .frozen-notice {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--sp-2) var(--sp-3);
    min-width: 0;
    margin-top: var(--sp-2);
    padding: var(--sp-1) var(--sp-3);
    border: 2px dashed var(--sig-warn);
    border-radius: var(--radius-input);
    background: color-mix(in srgb, var(--sig-warn) 12%, var(--bg-base));
    color: var(--fg-primary);
    font-size: var(--fs-label);
  }

  .frozen-text {
    display: inline-flex;
    flex-wrap: wrap;
    align-items: baseline;
    gap: var(--sp-1) var(--sp-3);
    min-width: 0;
  }

  .frozen-detail {
    color: var(--fg-secondary);
  }

  .frozen-resume {
    min-height: var(--ctl-sm);
    padding: 0 var(--sp-3);
    border: var(--border-strong);
    border-radius: var(--radius-input);
    background: var(--bg-raised);
    color: var(--fg-primary);
    font: inherit;
    font-weight: var(--fw-label);
    cursor: pointer;
  }

  .frozen-resume:hover {
    background: var(--bg-sunken);
  }

  .frozen-resume:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  /* 375: one row, timestamp and Resume side by side; the explanatory sentence is
     dropped (the ticker and the toggle already say what is frozen). */
  @media (max-width: 767px) {
    .frozen-notice {
      flex-wrap: nowrap;
      justify-content: space-between;
      gap: var(--sp-2);
    }

    .frozen-detail {
      display: none;
    }

    .frozen-resume {
      flex: 0 0 auto;
      min-height: var(--ctl-touch);
    }
  }
</style>
