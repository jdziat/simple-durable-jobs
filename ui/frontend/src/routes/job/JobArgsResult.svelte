<script lang="ts">
  import CopyButton from '../../lib/components/CopyButton.svelte'
  import JsonBlock from '../../lib/components/JsonBlock.svelte'
  import { createPayloadMemo } from '../../lib/payload'
  import type { JobDetail } from './jobModel'

  let { job }: { job: JobDetail } = $props()

  // A running job is read every 3s and returns the same bytes as a new array each time: decode and parse once.
  const prepareArgs = createPayloadMemo()
  const prepareResult = createPayloadMemo()
  let args = $derived(prepareArgs(job.args))
  let result = $derived(prepareResult(job.result))
</script>

<section class="args-box panel" aria-labelledby="args-h">
  <div class="panel-header">
    <h2 id="args-h">Arguments</h2>
    <CopyButton text={args.copy} label={args.copyKind === 'base64' ? 'Copy arguments as base64' : 'Copy arguments'} touch />
  </div>
  <JsonBlock payload={args} label="Arguments" />
</section>

<!-- Only when the server returned a result: a job that has not finished has none, and a
     handler that returns nothing stores nothing. -->
{#if result.kind !== 'empty'}
  <section class="result-box panel" aria-labelledby="result-h">
    <div class="panel-header">
      <h2 id="result-h">Result</h2>
      <CopyButton text={result.copy} label={result.copyKind === 'base64' ? 'Copy result as base64' : 'Copy result'} touch />
    </div>
    <JsonBlock payload={result} label="Result" />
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

  .panel-header {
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
</style>
