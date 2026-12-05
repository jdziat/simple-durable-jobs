<script lang="ts">
  import CopyButton from '../../lib/components/CopyButton.svelte'
  import JsonBlock from '../../lib/components/JsonBlock.svelte'
  import RelativeTime from '../../lib/components/RelativeTime.svelte'
  import { createPayloadMemo } from '../../lib/payload'
  import { uniqueReason, type JobDetail } from './jobModel'

  let { job }: { job: JobDetail } = $props()

  // Errors are text, not JSON: shown as sent, the cause line first, the rest on request.
  // A poll hands back the same text again: the memo keeps the view instead of rebuilding it.
  const prepareError = createPayloadMemo({ json: false })
  const prepareReason = createPayloadMemo({ json: false })
  let error = $derived(prepareError(job.lastError))
  let reasonText = $derived(job.deadLetterReason || job.lastError)
  // Only what the card above does not already say ("max retries exhausted", not the error again).
  let reason = $derived(prepareReason(uniqueReason(reasonText, job.lastError)))
  let attempts = $derived(`${job.attempt}/${job.maxRetries}`)
</script>

{#if job.lastError || job.deadLetteredAt}
  <!-- One card: the error, when it happened, and (when it applies) the dead-letter verdict as a strip inside it. -->
  <section class="error-box panel" aria-labelledby="err-h">
    <div class="panel-header">
      <h2 id="err-h">{job.lastError ? 'Last Error' : 'Failure'}</h2>
      {#if job.lastError}
        <CopyButton text={error.copy} label="Copy error" touch />
      {/if}
    </div>
    <!-- When it failed is on the lifecycle card; this line is only the attempt. -->
    <p class="attempt">Attempt {attempts}</p>
    {#if job.lastError}
      <JsonBlock payload={error} label="Last error" tone="error" />
    {/if}

    {#if job.deadLetteredAt}
      <div class="dead-letter-box">
        <div class="strip">
          <h2>Dead-letter</h2>
          <span class="when">Dead-lettered <RelativeTime ts={job.deadLetteredAt} mode="rel" /> after {attempts} attempts</span>
          <CopyButton text={() => reasonText} label="Copy dead-letter reason" touch />
        </div>
        {#if reason.kind !== 'empty'}
          <JsonBlock payload={reason} label="Dead-letter reason" />
        {/if}
      </div>
    {/if}
  </section>
{/if}

<style>
  .panel {
    display: grid;
    gap: var(--sp-3);
    padding: var(--sp-4);
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    box-shadow: inset 0 1px 0 var(--inset-sheen);
    min-width: 0;
  }

  /* Not colour alone: a heavy left edge, and the cause line is red while the trace is not. */
  .error-box {
    border-left: var(--sp-1) solid var(--sig-danger);
  }

  .panel-header,
  .strip {
    display: flex;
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

  .attempt {
    margin: 0;
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    font-feature-settings: var(--num);
  }

  /* The verdict is a strip of the same card (a tint and a rule), not a second box. */
  .dead-letter-box {
    display: grid;
    gap: var(--sp-2);
    margin-top: var(--sp-1);
    padding-top: var(--sp-3);
    border-top: 1px solid color-mix(in srgb, var(--sig-danger) 45%, var(--hairline));
  }

  .strip .when {
    flex: 1 1 auto;
    min-width: 0;
    color: var(--fg-primary);
    font-size: var(--fs-label);
  }

  .strip {
    flex-wrap: wrap;
  }

  .strip h2 {
    color: var(--sig-danger);
    white-space: nowrap;
  }
</style>
