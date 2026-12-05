<script lang="ts">
  import Button from '../../lib/components/Button.svelte'
  import RelativeTime from '../../lib/components/RelativeTime.svelte'
  import StatusBadge from '../../lib/components/StatusBadge.svelte'
  import { progressPct, progressWordsWithRoot, rootFailedNote, segmentPct } from '../../lib/workflowProgress'
  import { shortId } from '../../lib/pageTitle'
  import type { WorkflowRow } from '../../lib/workflowsModel'
  import { workflowHref } from '../job/jobModel'
  import type { WorkflowsPage } from './workflowsPage.svelte'

  let { page, row }: { page: WorkflowsPage; row: WorkflowRow } = $props()

  let seg = $derived(row.seg)
  let rootNote = $derived(rootFailedNote(row.rootStatus, seg))
  const width = (count: number) => `width:${segmentPct(count, seg.total)}%;`
</script>

<li class="wf-item" class:has-failures={row.failing}>
  <a href={workflowHref(row.rootId)} class="workflow-card" aria-label="View workflow {row.rootType}">
    <div class="card-header">
      <div class="card-title">
        <span class="job-type">{row.rootType || 'unknown'}</span>
        {#if row.strategy}<span class="strategy-badge">{row.strategy}</span>{/if}
      </div>
      <StatusBadge status={row.rootStatus} />
    </div>

    <div class="progress-section">
      <div
        class="progress-bar"
        role="progressbar"
        aria-valuenow={progressPct(seg)}
        aria-valuemin={0}
        aria-valuemax={100}
        aria-label={progressWordsWithRoot(seg, row.rootStatus)}
      >
        <div class="bar bar-completed" style={width(seg.completed)}></div>
        <div class="bar bar-failed" style={width(seg.failed)}></div>
        <div class="bar bar-running" style={width(seg.runningBar)}></div>
        <div class="bar bar-pending" style={width(seg.other)}></div>
        {#if rootNote}<span class="root-cap" aria-hidden="true"></span>{/if}
      </div>
      <div class="progress-text" title={seg.clamped ? 'The server reported more jobs than the total; the bar is clamped to fit.' : undefined}>
        <span>{seg.completed}/{seg.total} completed</span>
        {#if seg.failed > 0}<span class="failed-count">{seg.failed} failed</span>{/if}
        {#if seg.running > 0}<span title="Running and pending jobs together: the server's roll-up does not split them.">{seg.running} in progress</span>{/if}
        {#if seg.other > 0}<span title="Neither completed, failed nor in progress (for example cancelled).">{seg.other} other</span>{/if}
        {#if rootNote}<span class="failed-count root-failed">{rootNote}</span>{/if}
        {#if seg.clamped}<span class="clamped">counts exceed total</span>{/if}
      </div>
    </div>

    <div class="card-footer">
      <span class="created-time"><RelativeTime ts={row.createdAt} mode="rel" /></span>
      <span class="root-id" title={row.rootId}>{shortId(row.rootId)}</span>
    </div>
  </a>

  {#if row.failing}
    <div class="card-actions">
      <Button
        variant="secondary"
        size="sm"
        touch
        class="btn-open-failed"
        loading={page.isOpening(row.rootId)}
        ariaLabel={`Open failed job in ${row.rootType || 'workflow'} ${shortId(row.rootId)}`}
        onclick={() => void page.openFailed(row)}
      >Open failed job</Button>
    </div>
  {/if}
</li>

<style>
  .wf-item {
    display: grid;
    min-width: 0;
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    box-shadow: inset 0 1px 0 var(--inset-sheen);
    list-style: none;
    transition: border-color var(--dur-instant) var(--ease), background var(--dur-instant) var(--ease);
  }

  .wf-item:hover,
  .wf-item:has(.workflow-card:focus-visible) {
    border-color: var(--hairline-strong);
  }

  .wf-item.has-failures {
    border-color: color-mix(in srgb, var(--sig-danger) 45%, var(--hairline));
  }

  .workflow-card {
    display: block;
    min-height: 116px;
    padding: var(--sp-4);
    border-radius: var(--radius-panel);
    color: inherit;
    text-decoration: none;
  }

  .workflow-card:hover {
    background: color-mix(in srgb, var(--bg-raised) 86%, var(--bg-sunken));
  }

  .workflow-card:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: -2px;
  }

  .card-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-3);
    margin-bottom: var(--sp-3);
  }

  .card-title {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--sp-2);
    min-width: 0;
  }

  .job-type {
    color: var(--fg-primary);
    font-size: var(--fs-emph);
    font-weight: var(--fw-head);
    overflow-wrap: anywhere;
  }

  .strategy-badge {
    display: inline-flex;
    align-items: center;
    min-height: var(--sp-5);
    padding: 0 var(--sp-2);
    border: var(--border);
    border-radius: var(--radius-chip);
    background: var(--bg-sunken);
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
    font-size: var(--fs-label);
    text-transform: lowercase;
  }

  .progress-section {
    display: grid;
    gap: var(--sp-2);
    margin-bottom: var(--sp-3);
  }

  .progress-bar {
    position: relative;
    display: flex;
    width: 100%;
    height: 8px;
    overflow: hidden;
    border: var(--border);
    border-radius: var(--radius-chip);
    background: var(--bg-sunken);
  }

  .bar {
    height: 100%;
    min-width: 0;
    transition: width var(--dur-settle) var(--ease);
  }

  .bar-completed {
    background: var(--sig-ok);
  }

  /* A pattern as well as red, so failure reads without colour. */
  .bar-failed {
    background: repeating-linear-gradient(135deg, var(--sig-danger) 0 var(--sp-1), color-mix(in srgb, var(--sig-danger) 55%, var(--bg-sunken)) var(--sp-1) var(--sp-2));
  }

  .bar-running {
    background: var(--sig-info);
  }

  /* The remainder is not "pending": the roll-up leaves cancelled jobs here, so it is neutral, not amber. */
  .bar-pending {
    background: var(--sig-neutral);
  }

  /* The root's own failure: a red hatched end-cap over the last stretch of the track, so the bar cannot read as a success. */
  .root-cap {
    position: absolute;
    inset: 0 0 0 auto;
    width: var(--sp-4);
    border-left: 2px solid var(--bg-raised);
    background: repeating-linear-gradient(135deg, var(--sig-danger) 0 var(--sp-1), color-mix(in srgb, var(--sig-danger) 55%, var(--bg-sunken)) var(--sp-1) var(--sp-2));
  }

  .progress-text {
    display: flex;
    flex-wrap: wrap;
    gap: var(--sp-1) var(--sp-3);
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
    font-size: var(--fs-label);
  }

  .failed-count {
    color: var(--sig-danger);
    font-weight: var(--fw-head);
  }

  .clamped {
    color: var(--sig-warn);
  }

  .card-footer {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-3);
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  .root-id {
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
  }

  .card-actions {
    display: flex;
    padding: 0 var(--sp-4) var(--sp-3);
  }
</style>
