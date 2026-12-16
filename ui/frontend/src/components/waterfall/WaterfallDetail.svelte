<script lang="ts">
  import CopyButton from '../../lib/components/CopyButton.svelte'
  import JsonBlock from '../../lib/components/JsonBlock.svelte'
  import StatusBadge from '../../lib/components/StatusBadge.svelte'
  import StatusGlyph from '../../lib/components/StatusGlyph.svelte'
  import { preparePayload } from '../../lib/payload'
  import { absolute } from '../../lib/time'
  import { shortId } from '../../lib/pageTitle'
  import { jobHref } from '../../routes/job/jobModel'
  import { formatDuration, jobDurationMs } from '../../lib/waterfall/geometry'
  import type { Job, FanOut } from '../../lib/gen/jobs/v1/jobs_pb'

  type Selection = { kind: 'job'; job: Job } | { kind: 'fanout'; fanOut: FanOut; status: string }

  let {
    selection,
    now,
    onClose,
    onOpen,
  }: {
    selection: Selection
    now: number
    onClose: () => void
    onOpen?: (jobId: string) => void
  } = $props()

  function when(value: { toDate?: () => Date } | undefined): string {
    if (!value?.toDate) return '-'
    const date = value.toDate()
    return Number.isNaN(date.getTime()) ? '-' : absolute(date)
  }

  let job = $derived(selection.kind === 'job' ? selection.job : null)
  let dur = $derived(job ? jobDurationMs(job, now) : null)
  // Parsed only for the job on screen, never for the whole tree.
  let args = $derived(job ? preparePayload(job.args) : null)
  let result = $derived(job ? preparePayload(job.result) : null)
  let error = $derived(job ? preparePayload(job.lastError, { json: false }) : null)
</script>

<aside class="detail-panel" aria-label={job ? `Details for ${job.type}` : 'Details for fan-out'}>
  <div class="detail-header">
    <div class="detail-title-row">
      {#if job}
        <StatusGlyph status={job.status} size={14} />
        <h3>{job.type}</h3>
        <StatusBadge status={job.status} />
      {:else if selection.kind === 'fanout'}
        <StatusGlyph status={selection.status} size={14} />
        <h3>Fan-out: {selection.fanOut.strategy}</h3>
        <StatusBadge status={selection.status} />
      {/if}
    </div>
    <div class="detail-actions">
      {#if job && onOpen}
        <button class="btn-view" type="button" onclick={() => onOpen?.(job.id)}>View full detail</button>
      {/if}
      <button class="btn-close" type="button" onclick={onClose} aria-label="Close details">&times;</button>
    </div>
  </div>

  {#if job}
    <div class="detail-grid">
      <section class="detail-section" aria-label="Identifiers">
        <h4>Identifiers</h4>
        <div class="detail-field"><span class="detail-label">Job ID</span><span class="detail-value mono">{job.id}</span><CopyButton text={job.id} label="Copy job id" touch /></div>
        <div class="detail-field"><span class="detail-label">Queue</span><span class="detail-value">{job.queue}</span></div>
        <div class="detail-field"><span class="detail-label">Priority</span><span class="detail-value">{job.priority}</span></div>
        <div class="detail-field"><span class="detail-label">Attempts</span><span class="detail-value">{job.attempt}/{job.maxRetries}</span></div>
        {#if job.fanOutId}
          <div class="detail-field"><span class="detail-label">Fan-out</span><span class="detail-value mono" title={job.fanOutId}>{shortId(job.fanOutId)} · index {job.fanOutIndex}</span><CopyButton text={job.fanOutId} label="Copy fan-out id" touch /></div>
        {/if}
        {#if job.parentJobId}
          <div class="detail-field"><span class="detail-label">Parent job</span><a class="detail-value mono" href={jobHref(job.parentJobId)} title={job.parentJobId}>{shortId(job.parentJobId)}</a><CopyButton text={job.parentJobId} label="Copy parent job id" touch /></div>
        {/if}
        {#if job.rootJobId}
          <div class="detail-field"><span class="detail-label">Root job</span><a class="detail-value mono" href={jobHref(job.rootJobId)} title={job.rootJobId}>{shortId(job.rootJobId)}</a><CopyButton text={job.rootJobId} label="Copy root job id" touch /></div>
        {/if}
      </section>

      <section class="detail-section" aria-label="Timing">
        <h4>Timing</h4>
        <div class="detail-field"><span class="detail-label">Created</span><span class="detail-value">{when(job.createdAt)}</span></div>
        <div class="detail-field"><span class="detail-label">Started</span><span class="detail-value">{when(job.startedAt)}</span></div>
        <div class="detail-field"><span class="detail-label">Completed</span><span class="detail-value">{when(job.completedAt)}</span></div>
        {#if dur !== null}
          <div class="detail-field"><span class="detail-label">Duration</span><span class="detail-value highlight">{formatDuration(dur)}</span></div>
        {/if}
      </section>

      {#if args && args.kind !== 'empty'}
        <section class="detail-section wide" aria-label="Arguments">
          <h4>Arguments</h4>
          <JsonBlock payload={args} label="Arguments" />
        </section>
      {/if}
      {#if result && result.kind !== 'empty'}
        <section class="detail-section wide" aria-label="Result">
          <h4>Result</h4>
          <JsonBlock payload={result} label="Result" />
        </section>
      {/if}
      {#if error && error.kind !== 'empty'}
        <section class="detail-section wide" aria-label="Error">
          <h4>Error</h4>
          <JsonBlock payload={error} label="Error" tone="error" />
        </section>
      {/if}
    </div>
  {:else if selection.kind === 'fanout'}
    {@const fo = selection.fanOut}
    <div class="detail-grid">
      <section class="detail-section" aria-label="Configuration">
        <h4>Configuration</h4>
        <div class="detail-field"><span class="detail-label">Fan-out</span><span class="detail-value mono" title={fo.id}>{shortId(fo.id)}</span><CopyButton text={fo.id} label="Copy fan-out id" touch /></div>
        <div class="detail-field"><span class="detail-label">Parent job</span><a class="detail-value mono" href={jobHref(fo.parentJobId)} title={fo.parentJobId}>{shortId(fo.parentJobId)}</a><CopyButton text={fo.parentJobId} label="Copy parent job id" touch /></div>
        <div class="detail-field"><span class="detail-label">Strategy</span><span class="detail-value">{fo.strategy}</span></div>
        {#if fo.threshold > 0}
          <div class="detail-field"><span class="detail-label">Threshold</span><span class="detail-value">{(fo.threshold * 100).toFixed(0)}%</span></div>
        {/if}
        <div class="detail-field"><span class="detail-label">Cancel on fail</span><span class="detail-value">{fo.cancelOnFail ? 'Yes' : 'No'}</span></div>
        <div class="detail-field"><span class="detail-label">Timeout</span><span class="detail-value">{when(fo.timeoutAt)}</span></div>
      </section>

      <section class="detail-section" aria-label="Progress">
        <h4>Progress</h4>
        <div class="detail-field"><span class="detail-label">Total</span><span class="detail-value">{fo.totalCount}</span></div>
        <div class="detail-field"><span class="detail-label">Completed</span><span class="detail-value ok">{fo.completedCount}</span></div>
        <div class="detail-field"><span class="detail-label">Failed</span><span class="detail-value danger">{fo.failedCount}</span></div>
        <div class="detail-field"><span class="detail-label">Cancelled</span><span class="detail-value">{fo.cancelledCount}</span></div>
        <div class="detail-field"><span class="detail-label">Created</span><span class="detail-value">{when(fo.createdAt)}</span></div>
        <div class="detail-field"><span class="detail-label">Updated</span><span class="detail-value">{when(fo.updatedAt)}</span></div>
      </section>
    </div>
  {/if}
</aside>

<style>
  .detail-panel {
    padding: var(--sp-4);
    border-top: 2px solid var(--accent);
    background: var(--bg-sunken);
  }

  .detail-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-3);
    margin-bottom: var(--sp-4);
  }

  .detail-title-row,
  .detail-actions {
    display: flex;
    align-items: center;
    gap: var(--sp-2);
    min-width: 0;
  }

  h3 {
    margin: 0;
    color: var(--fg-primary);
    font-size: var(--fs-section);
    font-weight: var(--fw-head);
    overflow-wrap: anywhere;
  }

  .btn-view,
  .btn-close {
    min-height: var(--ctl-md);
    border: var(--border);
    border-radius: var(--radius-input);
    background: var(--bg-raised);
    color: var(--fg-primary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    cursor: pointer;
  }

  .btn-view {
    padding: 0 var(--sp-3);
    border-color: var(--accent);
    color: var(--accent-text);
  }

  .btn-close {
    width: var(--ctl-md);
  }

  .btn-view:hover,
  .btn-close:hover {
    border-color: var(--hairline-strong);
    background: var(--bg-sunken);
  }

  .btn-view:focus-visible,
  .btn-close:focus-visible,
  .detail-value:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  .detail-grid {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: var(--sp-4);
  }

  .detail-section {
    min-width: 0;
    padding: var(--sp-3);
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
  }

  .detail-section.wide {
    grid-column: 1 / -1;
  }

  h4 {
    margin: 0 0 var(--sp-2);
    color: var(--fg-secondary);
    font-size: var(--fs-micro);
    font-weight: var(--fw-label);
    letter-spacing: var(--tracking-caps);
    text-transform: uppercase;
  }

  /* Label and value sit side by side in a fixed first column, so the eye does not cross the panel to pair them. */
  .detail-field {
    display: grid;
    grid-template-columns: 8rem minmax(0, 1fr) auto;
    align-items: center;
    gap: var(--sp-3);
    min-height: var(--ctl-md);
    padding: var(--sp-1) 0;
  }

  .detail-label {
    color: var(--fg-secondary);
    font-size: var(--fs-micro);
    font-weight: var(--fw-label);
    letter-spacing: var(--tracking-caps);
    text-transform: uppercase;
  }

  .detail-value {
    min-width: 0;
    color: var(--fg-primary);
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
    overflow-wrap: anywhere;
  }

  a.detail-value {
    color: var(--accent-text);
    text-decoration: none;
  }

  a.detail-value:hover {
    text-decoration: underline;
  }

  .detail-value.highlight {
    color: var(--accent-text);
    font-weight: var(--fw-head);
  }

  .detail-value.ok { color: var(--sig-ok); }
  .detail-value.danger { color: var(--sig-danger); }

  .mono {
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
  }

  @media (max-width: 767px) {
    .detail-grid {
      grid-template-columns: 1fr;
    }

    .detail-header {
      align-items: flex-start;
      flex-direction: column;
    }

    .btn-view,
    .btn-close {
      min-height: var(--ctl-touch);
    }

    .btn-close {
      width: var(--ctl-touch);
    }
  }
</style>
