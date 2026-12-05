<script lang="ts">
  import { onDestroy } from 'svelte'
  import Button from '../../lib/components/Button.svelte'
  import { idLabel } from '../../lib/jobsRows'
  import { absolute } from '../../lib/time'
  import { MAX_BULK, type JobsPageController } from './jobsPage.svelte'

  let { page }: { page: JobsPageController } = $props()

  let count = $derived(page.selected.size)
  let result = $derived(page.bulkResult)
  let verb = $derived(result?.action === 'delete' ? 'deleted' : 'retried')
  let notShown = $derived(count - page.onPageCount)
  let retryBlocked = $derived(page.retryReason)
  let stale = $derived(page.allMatchingStale)
  let busy = $derived(page.bulkBusy || page.walking)
  let showWhy = $state(false)
  let barHeight = $state(0)

  // "2 pending" / "3 failed, 1 pending": the one-line breakdown. Everything else is in the tooltip.
  let breakdown = $derived(
    [...page.scope.byStatus.map(([s, n]) => `${n} ${s}`), ...(page.scope.unknown ? [`${page.scope.unknown} not shown`] : [])].join(', '),
  )
  let tooltip = $derived(
    [
      page.where,
      page.allMatching ? `${count} matching at ${absolute(page.allMatchingAt)}` : notShown > 0 ? `${page.onPageCount} on this page, ${notShown} not shown` : 'all on this page',
      'The selection is cleared when the filters, sort or page change.',
    ].filter(Boolean).join('. '),
  )

  // The page reserves room for the bar from its measured height (a fixed bar on phones would
  // otherwise cover the last row), and rows keep clear of it when keyboard focus scrolls them.
  $effect(() => {
    if (count > 0 && barHeight > 0) document.documentElement.style.setProperty('--bulk-bar-h', `${barHeight}px`)
    else document.documentElement.style.removeProperty('--bulk-bar-h')
  })
  onDestroy(() => document.documentElement.style.removeProperty('--bulk-bar-h'))

  // The live region speaks selection changes and results; it is always mounted so the first
  // change is announced. A stale selection is announced here, and only here.
  let announcement = $derived(
    result
      ? `${result.count} ${verb}, ${result.skipped.length} skipped`
      : count > 0
        ? stale
          ? 'The list changed since the selection was taken. Select again before acting.'
          : `${page.scope.noun} selected${page.allMatching ? `, all matching the filters at ${absolute(page.allMatchingAt)}` : ''}`
        : page.selectionNote,
  )
</script>

<div class="visually-hidden" role="status" aria-live="polite" aria-atomic="true" data-testid="bulk-announcer">{announcement}</div>

{#if count > 0}
  <div
    class="bulk-bar"
    role="toolbar"
    aria-label="Bulk actions"
    data-testid="bulk-bar"
    title={tooltip}
    bind:offsetHeight={barHeight}
  >
    <div class="summary" data-testid="bulk-count">
      <span class="what"><strong>{count}</strong> selected · {breakdown}{page.allMatching ? ' · all matching' : ''}</span>
      {#if stale}
        <span class="warn">The list changed since you selected.
          <button type="button" class="link" onclick={() => void page.selectAllMatching()}>Select all again</button>
        </span>
      {:else if page.walking}
        <span class="where">Selecting every matching job…</span>
      {:else if page.canSelectAllMatching}
        <button type="button" class="link" onclick={() => void page.selectAllMatching()}>Select all {page.total} matching</button>
      {:else if page.pageState === 'all' && page.tooManyToSelectAll && !page.allMatching}
        <span class="where">{page.total} match; bulk actions take at most {MAX_BULK} at a time</span>
      {/if}
    </div>
    <div class="buttons">
      <span class="retry-wrap" title={retryBlocked || `Retry ${page.retryableCount} ${page.retryableCount === 1 ? 'job' : 'jobs'}: restarts from the beginning, checkpoints cleared.`} data-testid="retry-wrap">
        <Button
          variant="secondary"
          size="sm"
          class="bulk-retry"
          loading={page.bulkBusy}
          disabled={busy || stale || count > MAX_BULK || !!retryBlocked}
          describedby={retryBlocked ? 'retry-why' : undefined}
          onclick={() => page.startBulk('retry')}
        >Retry</Button>
      </span>
      {#if retryBlocked}
        <span id="retry-why" class="visually-hidden">Retry unavailable: {retryBlocked}</span>
        <button type="button" class="hint-btn" aria-expanded={showWhy} onclick={() => { showWhy = !showWhy }}>Retry unavailable <span aria-hidden="true">ⓘ</span></button>
      {/if}
      <Button
        variant="destructive"
        size="sm"
        class="bulk-delete"
        disabled={busy || stale || count > MAX_BULK}
        onclick={() => page.startBulk('delete')}
      >Delete</Button>
      <Button variant="ghost" size="sm" class="bulk-clear" onclick={page.dismissSelection}>Clear selection</Button>
    </div>
    {#if retryBlocked && showWhy}
      <p class="why" data-testid="retry-reason">{retryBlocked}</p>
    {/if}
  </div>
{/if}

{#if result}
  <div class="bulk-result" data-testid="bulk-result" role="group" aria-label="Bulk action result">
    <div class="head">
      <span class="line">
        <span class="of">Result of: {result.label}</span>
        <strong>{result.count}</strong> {verb}{#if result.skipped.length > 0}, <strong>{result.skipped.length}</strong> skipped{/if}
      </span>
      <button type="button" class="dismiss" aria-label="Dismiss result" onclick={page.dismissBulkResult}>×</button>
    </div>
    {#if result.skipped.length > 0}
      <details>
        <summary>Why {result.skipped.length === 1 ? 'was 1' : `were ${result.skipped.length}`} skipped?</summary>
        <ul>
          {#each result.skipped as skip (skip.id)}
            <li><span class="mono" title={skip.id}>{skip.type || 'job'} {idLabel(skip.id)}</span> <span class="reason" title={`Server said: ${skip.raw}`}>{skip.reason}</span></li>
          {/each}
        </ul>
      </details>
    {/if}
    <div class="next">
      {#if page.skippedRetryable > 0}
        <button type="button" class="ctl" onclick={page.retrySkipped}>Retry {page.skippedRetryable} skipped</button>
      {/if}
      {#if page.skippedInWorkflow}
        <a class="ctl" href="#/workflows">View workflows</a>
      {/if}
      <button type="button" class="ctl" onclick={page.dismissBulkResult}>Dismiss</button>
    </div>
  </div>
{/if}

<style>
  /* Sticky at the top on wide screens (its containing block is the whole page, so a 60-row
     list scrolls under it); fixed above the bottom nav on phones, where thumbs live. */
  .bulk-bar {
    position: sticky;
    top: calc(var(--chrome-h) + var(--sp-2));
    z-index: 20;
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-2) var(--sp-4);
    padding: var(--sp-2) var(--sp-3);
    border: 1px solid var(--accent);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    box-shadow: var(--shadow-overlay);
    font-size: var(--fs-label);
  }

  .summary {
    display: grid;
    gap: 2px;
    min-width: 0;
    font-family: var(--font-mono);
  }

  .where {
    color: var(--fg-secondary);
  }

  .warn {
    color: var(--sig-warn);
  }

  .buttons {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--sp-2);
  }

  /* Solid danger fill in both themes: the text colour is the page background, which clears 4.5:1
     on --sig-danger in dark (#11151F on #FF5C5C) and light (#FFFFFF on #C42222). */
  .bulk-bar :global(.bulk-delete:not(:disabled)) {
    border-color: var(--sig-danger);
    background: var(--sig-danger);
    color: var(--bg-raised);
    font-weight: var(--fw-head);
  }

  .bulk-bar :global(.bulk-delete:hover:not(:disabled)) {
    background: color-mix(in srgb, var(--sig-danger) 88%, var(--fg-primary));
    color: var(--bg-raised);
    box-shadow: none;
  }

  .bulk-bar :global(.bulk-clear) {
    white-space: nowrap;
  }

  @media (max-width: 639px) {
    .bulk-bar {
      position: fixed;
      top: auto;
      right: var(--sp-3);
      bottom: calc(var(--chrome-h) + env(safe-area-inset-bottom, 0px) + var(--sp-2));
      left: var(--sp-3);
      z-index: 30;
    }

    .buttons {
      flex: 1 1 100%;
    }

    .bulk-bar :global(.btn),
    .hint-btn {
      min-height: var(--ctl-touch);
      padding: 0 var(--sp-4);
    }

    .link {
      min-height: var(--ctl-touch);
    }

    .bulk-bar :global(.bulk-clear) {
      margin-left: auto;
    }
  }

  .retry-wrap {
    display: inline-flex;
  }

  .hint-btn {
    min-height: 24px;
    padding: 0 var(--sp-1);
    border: 0;
    background: transparent;
    color: var(--fg-secondary);
    font: inherit;
    font-size: var(--fs-label);
    cursor: pointer;
  }

  .hint-btn:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  .why {
    flex-basis: 100%;
    margin: 0;
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  .of {
    margin-right: var(--sp-3);
    color: var(--fg-secondary);
  }

  .next {
    display: flex;
    flex-wrap: wrap;
    gap: var(--sp-2);
    margin-top: var(--sp-2);
  }

  .next a {
    text-decoration: none;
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

  .link:focus-visible,
  .dismiss:focus-visible,
  summary:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  .bulk-result {
    padding: var(--sp-2) var(--sp-3);
    border: var(--border-strong);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    font-size: var(--fs-label);
  }

  .head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-2);
    font-family: var(--font-mono);
  }

  .dismiss {
    width: var(--ctl-sm);
    height: var(--ctl-sm);
    border: 0;
    border-radius: var(--radius-input);
    background: transparent;
    color: var(--fg-secondary);
    cursor: pointer;
  }

  summary {
    min-height: 24px;
    color: var(--fg-secondary);
    cursor: pointer;
  }

  ul {
    display: grid;
    gap: var(--sp-1);
    margin: var(--sp-2) 0 0;
    padding: 0;
    list-style: none;
  }

  li {
    display: flex;
    flex-wrap: wrap;
    gap: var(--sp-1) var(--sp-3);
  }

  .mono {
    font-family: var(--font-mono);
  }

  @media (max-width: 639px) {
    .dismiss {
      width: var(--ctl-touch);
      height: var(--ctl-touch);
    }
  }

  .reason {
    color: var(--fg-secondary);
  }
</style>
