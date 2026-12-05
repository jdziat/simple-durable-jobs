<script lang="ts">
  import { isPlainClick } from '../../lib/backNav'
  import StatusGlyph from '../../lib/components/StatusGlyph.svelte'
  import { jobHref } from '../job/jobModel'
  import { failedRows, type WorkflowJob } from './workflowModel'

  let {
    jobs,
    onJump,
    heading = 'Failed jobs',
  }: {
    jobs: readonly WorkflowJob[]
    /** On the workflow page a link jumps to its row in the timeline (the one place failures are filtered). Without it the link opens the job. */
    onJump?: (id: string) => void
    /** "Failed jobs" on the workflow page; "Also failed in this workflow" on a job's page. */
    heading?: string
  } = $props()

  function follow(event: MouseEvent, id: string) {
    if (!onJump || !isPlainClick(event)) return
    event.preventDefault()
    onJump(id)
  }

  let failed = $derived(failedRows(jobs))
  let total = $derived(failed.rows.length + failed.more)
</script>

{#if total > 0}
  <section class="failures panel" aria-labelledby="wf-failed-h">
    <div class="head">
      <h2 id="wf-failed-h">{heading} ({total})</h2>
    </div>
    <ul>
      {#each failed.rows as row (row.id)}
        <li>
          <a href={jobHref(row.id)} title={onJump ? 'Show in the timeline' : row.id} onclick={(event) => follow(event, row.id)}>
            <StatusGlyph status="failed" />
            <span class="type">{row.type}</span>
            <span class="id">{row.short}</span>
            {#if row.deadLettered}<span class="dl">dead-lettered</span>{/if}
            <span class="reason">{row.reason || 'no error recorded'}</span>
          </a>
        </li>
      {/each}
    </ul>
    {#if failed.more > 0}
      <p class="more">and {failed.more} more: use "Show failed only" in the timeline to see them all.</p>
    {/if}
  </section>
{/if}

<style>
  .panel {
    display: grid;
    gap: var(--sp-3);
    padding: var(--sp-4);
    border: var(--border);
    border-left: var(--sp-1) solid var(--sig-danger);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    box-shadow: inset 0 1px 0 var(--inset-sheen);
    min-width: 0;
  }

  .head {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-3);
  }

  h2 {
    margin: 0;
    color: var(--fg-secondary);
    font-size: var(--fs-label);
    font-weight: var(--fw-head);
  }

  ul {
    display: grid;
    margin: 0;
    padding: 0;
    list-style: none;
  }

  li + li {
    border-top: var(--border);
  }

  a {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--sp-1) var(--sp-3);
    min-height: var(--ctl-md);
    padding: var(--sp-1) 0;
    color: inherit;
    text-decoration: none;
  }

  a:hover .type {
    color: var(--accent-text);
    text-decoration: underline;
  }

  .type {
    color: var(--fg-primary);
    font-weight: var(--fw-head);
  }

  .id,
  .dl {
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
  }

  .dl {
    color: var(--sig-danger);
  }

  .reason {
    flex: 1 1 14rem;
    min-width: 0;
    overflow: hidden;
    color: var(--sig-danger);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .more {
    margin: 0;
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  @media (max-width: 767px) {
    a {
      min-height: var(--ctl-touch);
    }

    .reason {
      flex-basis: 100%;
      white-space: normal;
      overflow-wrap: anywhere;
    }
  }
</style>
