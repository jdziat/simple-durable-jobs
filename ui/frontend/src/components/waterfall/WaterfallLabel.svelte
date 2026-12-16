<script lang="ts">
  import StatusBadge from '../../lib/components/StatusBadge.svelte'
  import StatusGlyph from '../../lib/components/StatusGlyph.svelte'
  import { isPlainClick } from '../../lib/backNav'
  import type { Row } from '../../lib/waterfall/geometry'
  import type { Job, FanOut } from '../../lib/gen/jobs/v1/jobs_pb'

  let {
    row,
    compact = false,
    current = false,
    onJobClick,
  }: {
    row: Row<Job, FanOut>
    compact?: boolean
    /** The page is about this job: say so in words, not only with an edge. */
    current?: boolean
    onJobClick?: (jobId: string) => void
  } = $props()

  // A plain click goes through the app router; a modified click (new tab) is the browser's.
  function follow(event: MouseEvent, jobId: string) {
    event.stopPropagation()
    if (!onJobClick || !isPlainClick(event)) return
    event.preventDefault()
    onJobClick(jobId)
  }
</script>

{#if row.kind === 'fanout'}
  <div class="fanout-label" class:compact style:padding-left={`calc(var(--sp-4) * ${row.level - 1})`}>
    <span class="strategy-badge">{row.fanOut.strategy || 'fanout'}</span>
    <span class="fanout-progress">{row.fanOut.completedCount}/{row.fanOut.totalCount} completed</span>
    {#if row.fanOut.failedCount > 0}
      <span class="fanout-failed">{row.fanOut.failedCount} failed</span>
    {/if}
    <StatusBadge status={row.status} />
  </div>
{:else}
  <div class="job-label" class:compact style:padding-left={`calc(var(--sp-4) * ${row.level - 1})`}>
    <StatusGlyph status={row.job.status} />
    <!-- tabindex -1: the row is the one tab stop; Enter on the row opens this link's target. -->
    <a href={`#/jobs/${encodeURIComponent(row.job.id)}`} class="job-link" class:has-here={current} tabindex="-1" onclick={(event) => follow(event, row.job.id)}>
      <!-- The "this job" mark is its own flex item: the type name is what gets the ellipsis, never the mark (it used to sit
           inside the clipped name and lose its right edge). -->
      <span class="job-type-line"><span class="job-type">{row.job.type}</span>{#if current}<span class="here">this job</span>{/if}</span>
      <span class="job-id">{row.job.id}</span>
      <span class="queue-badge">{row.job.queue}</span>
    </a>
    <StatusBadge status={row.job.status} />
  </div>
{/if}

<style>
  .fanout-label,
  .job-label {
    display: flex;
    align-items: center;
    gap: var(--sp-2);
    min-width: 0;
    width: 100%;
    overflow: hidden;
  }

  .fanout-label {
    white-space: nowrap;
  }

  .strategy-badge,
  .queue-badge {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    min-height: var(--sp-5);
    border: var(--border);
    border-radius: var(--radius-chip);
    background: var(--bg-sunken);
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    font-feature-settings: var(--num);
    white-space: nowrap;
  }

  .strategy-badge {
    flex: 0 1 auto;
    max-width: 12ch;
    padding: 0 var(--sp-2);
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .queue-badge {
    flex: 0 0 auto;
    width: max-content;
    padding: 0 var(--sp-1);
  }

  .fanout-progress {
    flex: 1 1 auto;
    min-width: 0;
    overflow: hidden;
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-micro);
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .fanout-failed {
    flex: 0 0 auto;
    color: var(--sig-danger);
    font-family: var(--font-mono);
    font-size: var(--fs-micro);
    font-weight: var(--fw-head);
    white-space: nowrap;
  }

  .fanout-label :global(.status),
  .job-label :global(.status) {
    flex: 0 0 auto;
    max-width: none;
    overflow: visible;
    padding-inline: var(--sp-2);
    font-size: var(--fs-micro);
    text-overflow: clip;
  }

  .job-link {
    display: grid;
    min-height: 24px;
    grid-template-columns: minmax(0, 13ch) minmax(0, 1fr) max-content;
    align-items: center;
    flex: 1 1 auto;
    gap: var(--sp-2);
    min-width: 0;
    overflow: hidden;
    color: inherit;
    text-decoration: none;
  }

  .job-link:hover .job-type {
    color: var(--accent-text);
  }

  .job-type-line {
    display: flex;
    align-items: center;
    min-width: 0;
  }

  .job-link.has-here {
    grid-template-columns: minmax(0, 22ch) minmax(0, 1fr) max-content;
  }

  .job-type {
    min-width: 0;
    overflow: hidden;
    color: var(--fg-primary);
    font-size: var(--fs-body);
    font-weight: var(--fw-head);
    line-height: var(--lh-dense);
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .here {
    flex: none;
    margin-left: var(--sp-2);
    padding: 0 var(--sp-1);
    border: 1px solid var(--accent);
    border-radius: var(--radius-chip);
    color: var(--accent-text);
    font-family: var(--font-mono);
    font-size: var(--fs-micro);
    font-weight: var(--fw-label);
    letter-spacing: 0;
  }

  .job-id {
    min-width: 0;
    overflow: hidden;
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-micro);
    font-feature-settings: var(--num);
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  /* Stacked list: the link is the 44px first line; the queue moves under the id. */
  .job-label.compact .job-link {
    grid-template-columns: minmax(0, 1fr);
    grid-template-rows: auto auto;
    row-gap: 0;
    min-height: var(--ctl-touch);
    align-content: center;
  }

  .job-label.compact .queue-badge {
    display: none;
  }

  .fanout-label.compact {
    flex-wrap: wrap;
    white-space: normal;
  }
</style>
