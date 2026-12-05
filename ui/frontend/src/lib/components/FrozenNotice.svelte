<script lang="ts">
  import { absolute } from '../time'
  import { liveEvents } from '../stores/liveEvents.svelte'

  /** What stops refreshing: "Lists" on a list page, "This job" on a detail page. */
  let { scope = 'Lists' }: { scope?: string } = $props()
</script>

<!-- Shown on every route while the reader has frozen live updates, so a list that
     has stopped moving is never mistaken for a quiet system. -->
{#if liveEvents.paused}
  <div class="frozen-notice" role="status" data-testid="frozen-notice">
    <span class="frozen-text">
      <strong>Frozen at {absolute(liveEvents.pausedAt)}</strong>
      <span class="frozen-detail">{scope} {scope === 'Lists' ? 'are' : 'is'} not refreshing; the status bar still is.</span>
    </span>
    <button class="frozen-resume" type="button" onclick={() => liveEvents.setPaused(false)}>Resume</button>
  </div>
{/if}

<style>
  /* Sits in the header's reserved slot (PageHeader), so showing it moves nothing. */
  .frozen-notice {
    display: flex;
    flex-wrap: nowrap;
    align-items: center;
    gap: var(--sp-3);
    min-width: 0;
    height: var(--sp-12);
    padding: 0 0 0 var(--sp-4);
    border: 2px dashed var(--sig-warn);
    border-radius: var(--radius-input);
    background: color-mix(in srgb, var(--sig-warn) 12%, var(--bg-base));
    color: var(--fg-primary);
    font-size: var(--fs-body);
  }

  .frozen-text {
    display: inline-flex;
    align-items: baseline;
    gap: var(--sp-3);
    min-width: 0;
    overflow: hidden;
    white-space: nowrap;
  }

  .frozen-detail {
    overflow: hidden;
    text-overflow: ellipsis;
  }

  /* The sentence is the point of the notice: full-strength text at the body size, on a tint the contrast gate
     measures (check:contrast, "frozen notice text on its tinted fill"). */
  .frozen-detail {
    color: var(--fg-primary);
    font-size: var(--fs-body);
  }

  .frozen-resume {
    flex: 0 0 auto;
    align-self: stretch;
    min-height: var(--ctl-touch);
    margin: 0;
    padding: 0 var(--sp-4);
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
      justify-content: space-between;
      gap: var(--sp-2);
    }

    .frozen-detail {
      display: none;
    }

  }
</style>
