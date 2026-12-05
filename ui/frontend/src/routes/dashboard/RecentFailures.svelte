<script lang="ts">
  import Button from '../../lib/components/Button.svelte'
  import RelativeTime from '../../lib/components/RelativeTime.svelte'
  import StatusBadge from '../../lib/components/StatusBadge.svelte'
  import { FAILURE_ROWS } from '../../lib/dashboardModel'
  import { failureLine, DASHBOARD } from '../../lib/loadError'
  import { statusHref } from '../../lib/dashboardModel'
  import type { DashboardPage } from './dashboardPage.svelte'

  let { page }: { page: DashboardPage } = $props()

  let data = $derived(page.failures)
  let error = $derived(page.failuresError)
</script>

<section class="recent-failures panel" aria-labelledby="recent-failures-h">
  <div class="panel-head">
    <h2 id="recent-failures-h" title="Newest first, by when each job failed (dead-lettered jobs included)">Recent failures</h2>
    {#if data && data.total > 0}
      <a class="panel-link" href={statusHref('failed')}>{data.total > FAILURE_ROWS ? `View all ${data.total.toLocaleString('en-US')}` : 'View in Jobs'}</a>
    {/if}
  </div>

  {#if page.failuresLoading && !data}
    <ul class="rows" aria-busy="true" aria-label="Loading recent failures">
      {#each Array.from({ length: 3 }) as _}
        <li class="row skeleton-row"><span class="skeleton" style="width:38%"></span><span class="skeleton" style="width:72%"></span></li>
      {/each}
    </ul>
  {:else if error && !data}
    <!-- The call failed: say so. "No failures" is only ever the answer to a call that succeeded. -->
    <div class="inline-error" role="alert">
      <span>{failureLine(error, DASHBOARD)} Recent failures could not be loaded.</span>
      <Button variant="secondary" size="sm" touch onclick={() => void page.reloadFailures()}>Reload</Button>
    </div>
  {:else if data && data.rows.length === 0}
    <p class="calm" role="status">No failures</p>
  {:else if data}
    <ul class="rows" class:stale={!!error}>
      {#each data.rows as row (row.id)}
        <li class="row">
          <a class="failure-link" href={row.href}>
            <span class="line">
              <span class="f-type">{row.type}</span>
              {#if row.deadLettered}<StatusBadge status="dead-lettered" />{/if}
              <span class="f-meta"><span>{row.queue}</span>{#if row.at}<span aria-hidden="true">·</span><RelativeTime ts={row.at} mode="rel" live />{/if}</span>
            </span>
            <span class="f-reason" class:none={!row.reason}>{row.reason || 'No error message recorded'}</span>
          </a>
        </li>
      {/each}
    </ul>
    {#if error}
      <p class="note" role="status">Could not refresh. Showing the last list that loaded.</p>
    {/if}
  {/if}
</section>

<style>
  .panel {
    display: grid;
    align-content: start;
    gap: var(--sp-2);
    min-width: 0;
    padding: var(--sp-3) var(--sp-4) var(--sp-4);
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    box-shadow: inset 0 1px 0 var(--inset-sheen);
  }

  .panel-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-3);
    min-height: var(--ctl-md);
  }

  h2 {
    color: var(--fg-primary);
    font-size: var(--fs-section);
    font-weight: var(--fw-head);
  }

  .panel-link {
    display: inline-flex;
    align-items: center;
    min-height: var(--ctl-md);
    color: var(--accent-text);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    text-decoration: none;
  }

  .panel-link:hover {
    text-decoration: underline;
  }

  .panel-link:focus-visible,
  .failure-link:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: -2px;
  }

  .rows {
    display: grid;
    margin: 0;
    padding: 0;
    list-style: none;
  }

  .rows.stale {
    opacity: 0.78;
  }

  .row {
    border-top: var(--border);
  }

  .failure-link {
    display: grid;
    gap: var(--sp-1);
    min-height: var(--ctl-touch);
    padding: var(--sp-2) var(--sp-1);
    color: inherit;
    text-decoration: none;
  }

  .failure-link:hover {
    background: var(--bg-sunken);
  }

  .line {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--sp-1) var(--sp-3);
    min-width: 0;
  }

  .f-type {
    color: var(--fg-primary);
    font-weight: var(--fw-label);
    overflow-wrap: anywhere;
  }

  .f-meta {
    display: inline-flex;
    gap: var(--sp-2);
    margin-left: auto;
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
  }

  .f-reason {
    overflow: hidden;
    color: var(--sig-danger);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .f-reason.none {
    color: var(--fg-secondary);
    font-family: var(--font-sans);
  }

  .calm {
    margin: 0;
    padding: var(--sp-3) 0 var(--sp-1);
    color: var(--fg-secondary);
    font-size: var(--fs-emph);
  }

  .note {
    margin: 0;
    color: var(--sig-warn);
    font-size: var(--fs-label);
  }

  .inline-error {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-2) var(--sp-3);
    padding: var(--sp-2) 0;
    color: var(--fg-primary);
  }

  .skeleton-row {
    display: grid;
    gap: var(--sp-2);
    min-height: var(--ctl-touch);
    padding: var(--sp-3) var(--sp-1);
  }

  .skeleton {
    display: inline-block;
    height: 10px;
    border-radius: var(--radius-chip);
    background: var(--skeleton);
  }

  @media (max-width: 639px) {
    .panel-link {
      min-height: var(--ctl-touch);
    }

    /* Where and when stay with the job they belong to, not floated to the far edge on a line of their own. */
    .f-meta {
      margin-left: 0;
    }
  }

</style>
