<script lang="ts">
  import AgeHeat from '../../lib/components/AgeHeat.svelte'
  import StatusBadge from '../../lib/components/StatusBadge.svelte'
  import { ageThresholds, displayStatus, isFailedStatus, selectLabel, idLabel, truncate, type JobItem, type RowAction } from '../../lib/jobsRows'
  import CopyButton from '../../lib/components/CopyButton.svelte'
  import ErrorPeek from './ErrorPeek.svelte'
  import JobActions from './JobActions.svelte'
  import { shouldOpenRow } from './rowClick'

  let {
    job,
    selected,
    onToggle,
    onOpen,
    onAction,
  }: {
    job: JobItem
    selected: boolean
    onToggle: (id: string, shift: boolean) => void
    onOpen: (job: JobItem) => void
    onAction: (action: RowAction, job: JobItem) => void
  } = $props()

  let status = $derived(displayStatus(job))
  let th = $derived(ageThresholds(job))
</script>

<li class="card-item" data-job-id={job.id}>
<div
  class="card"
  class:selected
  role="presentation"
  onclick={(event) => { if (shouldOpenRow(event)) onOpen(job) }}
>
  <div class="top">
    <label class="hit"><input type="checkbox" checked={selected} aria-label={selectLabel(job)} onclick={(event) => onToggle(job.id, event.shiftKey)} /></label>
    <a class="job-link" href={`#/jobs/${job.id}`} title={job.type}>{job.type || '—'}</a>
    <StatusBadge status={status} quiet={status === 'pending'} />
  </div>
  <dl>
    <div><dt>Queue</dt><dd class="mono">{job.queue || '—'}</dd></div>
    <div><dt>Age</dt><dd class="mono">{#if job.createdAt}<span title={th.note || undefined}><AgeHeat ts={job.createdAt} heat={th.heat} warnAfterSec={th.warn} dangerAfterSec={th.danger} /></span>{:else}—{/if}</dd></div>
    <div><dt>Attempts</dt><dd class="mono">{job.attempt}/{job.maxRetries}</dd></div>
  </dl>
  {#if job.lastError && isFailedStatus(job)}
    <ErrorPeek error={job.lastError} lines={2} />
  {/if}
  <div class="foot">
    <span class="id-group"><span class="id" title={job.id}>{idLabel(job.id)}</span><CopyButton text={job.id} /></span>
    <JobActions {job} {onAction} />
  </div>
</div>
</li>

<style>
  .card-item {
    list-style: none;
    /* Focus scrolling keeps the card clear of the fixed bulk bar and the sticky ticker. */
    scroll-margin-top: calc(var(--chrome-h) + var(--sp-4));
    scroll-margin-bottom: calc(var(--bulk-bar-h, 0px) + var(--chrome-h) + var(--sp-4));
  }

  .id-group {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-2);
  }

  .card {
    display: grid;
    gap: var(--sp-2);
    padding: var(--sp-3);
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    list-style: none;
  }

  .card.selected {
    border-color: var(--accent);
    background: color-mix(in srgb, var(--accent) 9%, var(--bg-raised));
  }

  .top {
    display: grid;
    grid-template-columns: auto minmax(0, 1fr) auto;
    align-items: center;
    gap: var(--sp-3);
  }

  .hit {
    display: flex;
    align-items: center;
    justify-content: center;
    width: var(--ctl-touch);
    height: var(--ctl-touch);
    margin: calc(var(--sp-2) * -1);
  }

  input[type='checkbox'] {
    width: 20px;
    height: 20px;
    margin: 0;
    accent-color: var(--accent);
  }

  input[type='checkbox']:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  .card:has(:focus-visible) {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  .job-link:focus-visible {
    outline: none;
  }

  /* The type may be long: two lines, then an ellipsis; the full name is in the title. */
  .job-link {
    display: -webkit-box;
    min-height: 24px;
    overflow: hidden;
    color: var(--fg-primary);
    font-weight: var(--fw-label);
    line-height: 1.35;
    overflow-wrap: anywhere;
    text-decoration: none;
    -webkit-box-orient: vertical;
    -webkit-line-clamp: 2;
    line-clamp: 2;
  }

  dl {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: var(--sp-1) var(--sp-3);
    margin: 0;
  }

  dl > div {
    display: flex;
    gap: var(--sp-2);
    min-width: 0;
  }

  dt {
    flex: none;
    min-width: 6ch;
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  dd {
    margin: 0;
    min-width: 0;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    font-size: var(--fs-label);
  }

  .mono,
  .id {
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
  }

  .foot {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-2);
  }

  .id {
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }
</style>
