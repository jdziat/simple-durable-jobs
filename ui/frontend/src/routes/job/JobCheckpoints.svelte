<script lang="ts">
  import CopyButton from '../../lib/components/CopyButton.svelte'
  import JsonBlock from '../../lib/components/JsonBlock.svelte'
  import RelativeTime from '../../lib/components/RelativeTime.svelte'
  import { headline, preparePayload, type PayloadView } from '../../lib/payload'
  import type { CheckpointItem } from './jobModel'

  let { checkpoints }: { checkpoints: CheckpointItem[] } = $props()

  // Only the rows the reader opens are parsed: a job can have hundreds of checkpoints.
  let expanded = $state<ReadonlySet<string>>(new Set())

  // A checkpoint that left (a retry clears them) must not stay "open" in memory.
  $effect(() => {
    const live = new Set(checkpoints.map((cp) => cp.id))
    if ([...expanded].some((id) => !live.has(id))) expanded = new Set([...expanded].filter((id) => live.has(id)))
  })

  function toggle(id: string) {
    const next = new Set(expanded)
    if (next.has(id)) next.delete(id)
    else next.add(id)
    expanded = next
  }

  // A checkpoint never changes once written, so its view is made once per id (and size) and kept:
  // a 3s poll hands back the same bytes in new arrays, and parsing every one each time is wasted.
  const views = new Map<string, { size: number; view: PayloadView }>()

  function payloadOf(cp: CheckpointItem): PayloadView {
    const size = cp.error ? cp.error.length : cp.result.length
    const hit = views.get(cp.id)
    if (hit && hit.size === size) return hit.view
    const view = cp.error ? preparePayload(cp.error, { json: false }) : preparePayload(cp.result)
    views.set(cp.id, { size, view })
    return view
  }

  // One line for the closed row, from the raw bytes' first line: cheap even for a large payload.
  function line(cp: CheckpointItem): string {
    if (cp.error) return headline(cp.error)
    if (cp.result.length === 0) return '—'
    return headline(new TextDecoder().decode(cp.result.subarray(0, 400)))
  }
</script>

{#if checkpoints.length > 0}
  <section class="checkpoints panel" aria-labelledby="cp-h">
    <h2 id="cp-h">Checkpoints</h2>
    <!-- svelte-ignore a11y_no_noninteractive_tabindex -->
    <div class="table-scroll" role="region" aria-label="Checkpoints" tabindex="0">
      <table>
        <thead>
          <tr>
            <th scope="col">Index</th>
            <th scope="col">Type</th>
            <th scope="col">Result</th>
            <th scope="col">Created</th>
          </tr>
        </thead>
        <tbody>
          {#each checkpoints as cp (cp.id)}
            {@const open = expanded.has(cp.id)}
            <tr>
              <td class="mono">{cp.callIndex}</td>
              <td class="mono">{cp.callType || '—'}</td>
              <td>
                <div class="checkpoint-result">
                  <button
                    type="button"
                    class:error-result={!!cp.error}
                    class="checkpoint-toggle"
                    aria-expanded={open}
                    onclick={() => toggle(cp.id)}
                  >{line(cp)}</button>
                  <!-- Nothing is parsed until this row is opened or copied. -->
                  <CopyButton text={() => payloadOf(cp).copy()} label="Copy checkpoint" touch />
                  {#if open}
                    <div class="expanded"><JsonBlock payload={payloadOf(cp)} label={`Checkpoint ${cp.callIndex}`} tone={cp.error ? 'error' : 'plain'} /></div>
                  {/if}
                </div>
              </td>
              <td><RelativeTime ts={cp.createdAt} mode="both" /></td>
            </tr>
          {/each}
        </tbody>
      </table>
    </div>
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

  h2 {
    margin: 0;
    color: var(--fg-secondary);
    font-size: var(--fs-label);
    font-weight: var(--fw-head);
  }

  .table-scroll {
    position: relative; /* containing block for the visually-hidden labels inside */
    overflow-x: auto;
  }

  .table-scroll:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  table {
    width: 100%;
    min-width: 40rem;
    border-collapse: collapse;
  }

  th,
  td {
    padding: var(--sp-2) var(--sp-3);
    border-bottom: var(--border);
    text-align: left;
    vertical-align: top;
  }

  th {
    color: var(--fg-secondary);
    font-size: var(--fs-label);
    font-weight: var(--fw-head);
  }

  .mono {
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
  }

  .checkpoint-result {
    display: grid;
    grid-template-columns: minmax(0, 1fr) auto;
    gap: var(--sp-2);
    align-items: start;
  }

  .expanded {
    grid-column: 1 / -1;
  }

  .checkpoint-toggle {
    min-height: var(--ctl-sm);
    overflow: hidden;
    padding: 0;
    border: 0;
    background: transparent;
    color: var(--fg-primary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    font-feature-settings: var(--num);
    text-align: left;
    text-overflow: ellipsis;
    white-space: nowrap;
    cursor: pointer;
  }

  .checkpoint-toggle:hover {
    color: var(--accent-text);
  }

  .checkpoint-toggle:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  .checkpoint-toggle.error-result {
    color: var(--sig-danger);
  }

  @media (max-width: 767px) {
    .checkpoint-toggle {
      min-height: var(--ctl-touch);
    }
  }
</style>
