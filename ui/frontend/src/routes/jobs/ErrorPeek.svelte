<script lang="ts">
  import CopyButton from '../../lib/components/CopyButton.svelte'
  import { truncate } from '../../lib/jobsRows'

  let { error, lines = 1 }: { error: string; lines?: 1 | 2 } = $props()

  let open = $state(false)
  let pointer = false
  let box = $state<HTMLElement>()
</script>

<!-- One line, always. Opening the peek is the reader's act (click, or keyboard
     focus), never hover, so a cursor passing down the list cannot make rows jump. -->
<div
  class="error-peek"
  class:two={lines === 2}
  class:open
  role="presentation"
  onfocusout={(event) => {
    const next = event.relatedTarget
    if (!(next instanceof Node) || !box?.contains(next)) open = false
  }}
  bind:this={box}
>
  <button
    type="button"
    class="error-peek-toggle"
    aria-expanded={open}
    aria-label="Toggle full error"
    title="Show full error"
    onpointerdown={() => { pointer = true }}
    onfocus={() => { if (!pointer) open = true }}
    onclick={() => { pointer = false; open = !open }}
  >{lines === 2 ? truncate(error, 400) : truncate(error)}</button>
  {#if open}
    <div class="error-peek-full">
      <pre>{error}</pre>
      <CopyButton text={error} />
    </div>
  {/if}
</div>

<style>
  .error-peek {
    min-width: 0;
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-body);
  }

  .error-peek-toggle {
    display: block;
    box-sizing: border-box;
    max-width: 100%;
    min-height: 24px;
    overflow: hidden;
    padding: 0;
    border: 0;
    background: transparent;
    color: inherit;
    font: inherit;
    text-align: left;
    text-overflow: ellipsis;
    white-space: nowrap;
    cursor: pointer;
  }

  /* Cards: two lines, then an ellipsis; opening the peek shows all of it. */
  .two .error-peek-toggle {
    display: -webkit-box;
    -webkit-box-orient: vertical;
    -webkit-line-clamp: 2;
    line-clamp: 2;
    line-height: 1.4;
    white-space: normal;
    overflow-wrap: anywhere;
  }

  .error-peek-toggle:hover {
    color: var(--fg-primary);
  }

  .error-peek-toggle:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 1px;
  }

  .error-peek-full {
    display: grid;
    grid-template-columns: minmax(0, 1fr) auto;
    gap: var(--sp-2);
    align-items: start;
    margin: var(--sp-1) 0 var(--sp-2);
    padding: var(--sp-2);
    border: var(--border);
    border-radius: var(--radius-input);
    background: var(--bg-sunken);
    white-space: normal;
  }

  pre {
    margin: 0;
    max-height: 160px;
    overflow: auto;
    white-space: pre-wrap;
    overflow-wrap: anywhere;
    color: var(--fg-primary);
  }
</style>
