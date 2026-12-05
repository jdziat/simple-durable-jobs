<script lang="ts">
  import { deltaFlash } from '../../lib/actions/deltaFlash'
  import AgeHeat from '../../lib/components/AgeHeat.svelte'
  import CopyButton from '../../lib/components/CopyButton.svelte'
  import Duration from '../../lib/components/Duration.svelte'
  import StatusBadge from '../../lib/components/StatusBadge.svelte'
  import { absolute } from '../../lib/time'
  import { ageThresholds, createdLabel, displayStatus, isFailedStatus, selectLabel, idLabel, type JobItem, type RowAction } from '../../lib/jobsRows'
  import JobActions from './JobActions.svelte'
  import ErrorPeek from './ErrorPeek.svelte'
  import { shouldOpenRow } from './rowClick'

  let {
    job,
    selected,
    flashing = false,
    onToggle,
    onOpen,
    onAction,
  }: {
    job: JobItem
    selected: boolean
    flashing?: boolean
    onToggle: (id: string, shift: boolean) => void
    onOpen: (job: JobItem) => void
    onAction: (action: RowAction, job: JobItem) => void
  } = $props()

  let status = $derived(displayStatus(job))
  let th = $derived(ageThresholds(job))
  let created = $derived(job.createdAt ? `Created ${job.createdAt.toLocaleString()} (${absolute(job.createdAt)})${th.note ? `. ${th.note}` : ''}` : '')
</script>

<tr
  class="job-row clickable"
  class:selected
  data-job-id={job.id}
  aria-selected={selected}
  onclick={(event) => { if (shouldOpenRow(event)) onOpen(job) }}
>
  <td class="sel">
    <label class="hit">
      <input
        type="checkbox"
        checked={selected}
        aria-label={selectLabel(job)}
        onclick={(event) => onToggle(job.id, event.shiftKey)}
      />
    </label>
  </td>
  <td class="job">
    <div class="line1">
      <a class="job-link" href={`#/jobs/${job.id}`} title={job.type}>{job.type || '—'}</a>
    </div>
    <div class="line2">
      <span class="id-group">
        <span class="id" title={job.id}>{idLabel(job.id)}</span>
        <span class="row-copy"><CopyButton text={job.id} /></span>
      </span>
      {#if job.lastError && isFailedStatus(job)}
        <ErrorPeek error={job.lastError} />
      {/if}
    </div>
  </td>
  <td class="queue"><span class="mono" title={job.queue}>{job.queue || '—'}</span></td>
  <td class="status-col">
    <span class:status-transition={flashing} class="status-cell" use:deltaFlash={status}>
      <StatusBadge status={status} quiet={status === 'pending'} />
    </span>
  </td>
  <td class="right"><span class="mono" use:deltaFlash={`${job.attempt}/${job.maxRetries}`}>{job.attempt}/{job.maxRetries}</span></td>
  <td class="right">
    {#if job.startedAt}
      <Duration from={job.startedAt} to={job.completedAt} />
    {:else}
      <span class="muted">—</span>
    {/if}
  </td>
  <td class="age" title={created}>
    {#if job.createdAt}
      <AgeHeat ts={job.createdAt} heat={th.heat} warnAfterSec={th.warn} dangerAfterSec={th.danger} />
      <span class="created">{createdLabel(job.createdAt)}</span>
    {:else}
      <span class="muted">—</span>
    {/if}
  </td>
  <td class="act"><JobActions {job} {onAction} /></td>
</tr>

<style>
  tr {
    cursor: pointer;
    /* A keyboard-focused row is never left under the sticky ticker or the sticky bulk bar. */
    scroll-margin-top: calc(var(--chrome-h) + var(--bulk-bar-h, 0px) + var(--sp-6));
    scroll-margin-bottom: var(--sp-4);
  }

  tr:hover,
  tr:focus-within {
    background: var(--bg-sunken);
  }

  /* Keyboard focus rings the whole row, inset so the table's scroll box never clips it. */
  tr:has(:focus-visible) {
    outline: 2px solid var(--focus-ring);
    outline-offset: -2px;
  }

  tr.selected {
    background: color-mix(in srgb, var(--accent) 9%, var(--bg-raised));
    box-shadow: inset 2px 0 0 var(--accent);
  }

  td {
    height: calc(var(--row-h) * 2);
    padding: var(--sp-1) var(--sp-3);
    border-bottom: var(--border);
    vertical-align: middle;
  }

  tr:last-child td {
    border-bottom: 0;
  }

  .sel {
    width: 36px;
    padding-right: 0;
  }

  input[type='checkbox'] {
    width: 16px;
    height: 16px;
    margin: 0;
    accent-color: var(--accent);
    cursor: pointer;
  }

  /* The label, not the 16px box, is the hit area: 28px square. */
  .hit {
    display: flex;
    align-items: center;
    justify-content: center;
    width: var(--ctl-sm);
    height: var(--ctl-sm);
    margin-left: calc(var(--sp-2) * -1);
    cursor: pointer;
  }

  input[type='checkbox']:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  /* max-width:0 + width:100% lets the cell take the leftover width and ellipsise. */
  .job {
    width: 100%;
    min-width: 200px;
    max-width: 0;
  }

  .line1,
  .line2 {
    display: flex;
    align-items: center;
    gap: var(--sp-2);
    min-width: 0;
  }

  .line2 {
    min-height: 24px;
    color: var(--fg-secondary);
  }

  .job-link {
    min-width: 0;
    /* A 24px-tall pointer target (WCAG 2.5.8), centred on the text. */
    min-height: 24px;
    line-height: 24px;
    overflow: hidden;
    color: var(--fg-primary);
    font-weight: var(--fw-label);
    text-overflow: ellipsis;
    text-decoration: none;
    white-space: nowrap;
  }

  .job-link:hover {
    text-decoration: underline;
    text-underline-offset: 3px;
  }

  .job-link:focus-visible {
    outline: none;
  }

  .id-group {
    display: inline-flex;
    flex: none;
    align-items: center;
    gap: var(--sp-1);
  }

  .id,
  .mono {
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
  }

  .id {
    font-size: var(--fs-label);
  }

  /* Reachable by keyboard (focus-within on the row) and by hover; never in the way otherwise. */
  .row-copy {
    opacity: 0;
    transition: opacity var(--dur-instant) var(--ease);
  }

  tr:hover .row-copy,
  tr:focus-within .row-copy,
  .row-copy:focus-within {
    opacity: 1;
  }

  .queue .mono {
    display: block;
    max-width: 14ch;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .right {
    text-align: right;
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
  }

  .age {
    white-space: nowrap;
  }

  .created {
    display: block;
    color: var(--fg-muted);
    font-family: var(--font-mono);
    font-size: var(--fs-micro);
    font-feature-settings: var(--num);
  }

  .act {
    text-align: right;
    white-space: nowrap;
  }

  .muted {
    color: var(--fg-secondary);
    font-family: var(--font-mono);
  }

  .status-cell {
    display: inline-block;
  }

  :global(.jobs-table .flash) {
    animation: cellFlash var(--dur-quick) var(--ease) 1;
  }

  tr:has(.status-transition) {
    animation: rowSweep var(--dur-sweep) var(--ease) 1;
  }

  @keyframes cellFlash {
    from { background: var(--accent-ring); }
    to { background: transparent; }
  }

  @keyframes rowSweep {
    from { outline: 2px solid var(--accent); outline-offset: -2px; }
    to { outline: 2px solid transparent; outline-offset: -2px; }
  }
</style>
