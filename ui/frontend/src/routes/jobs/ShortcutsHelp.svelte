<script lang="ts">
  import { onDestroy, onMount } from 'svelte'

  let { onClose }: { onClose: () => void } = $props()

  const keys: [string, string][] = [
    ['j / k', 'Next / previous job'],
    ['Enter', 'Open the focused job'],
    ['x', 'Select or deselect the focused job'],
    ['Shift + click', 'Select a range of jobs'],
    ['Esc', 'Clear the selection'],
    ['/', 'Focus search'],
    ['?', 'Show this list'],
  ]

  let dialog = $state<HTMLElement>()
  let closeBtn = $state<HTMLButtonElement>()
  let previous: HTMLElement | null = null

  onMount(() => {
    previous = document.activeElement instanceof HTMLElement ? document.activeElement : null
    closeBtn?.focus()
  })
  onDestroy(() => previous?.focus())

  function keydown(event: KeyboardEvent) {
    if (event.key === 'Escape' || event.key === '?') {
      event.preventDefault()
      event.stopPropagation()
      onClose()
    } else if (event.key === 'Tab') {
      // One control: keep focus on it.
      event.preventDefault()
      closeBtn?.focus()
    }
  }
</script>

<div class="backdrop" role="presentation" onkeydown={keydown} onclick={onClose}>
  <div bind:this={dialog} class="dialog" role="dialog" aria-modal="true" aria-labelledby="shortcuts-title" tabindex="-1" onclick={(e) => e.stopPropagation()} onkeydown={keydown}>
    <h2 id="shortcuts-title">Keyboard shortcuts</h2>
    <dl>
      {#each keys as [key, what]}
        <dt><kbd>{key}</kbd></dt>
        <dd>{what}</dd>
      {/each}
    </dl>
    <p class="note">Shortcuts pause while you type in a field. The command palette is Ctrl/Cmd + K.</p>
    <button bind:this={closeBtn} type="button" class="close" onclick={onClose}>Close</button>
  </div>
</div>

<style>
  .backdrop {
    position: fixed;
    inset: 0;
    z-index: 70;
    display: grid;
    place-items: center;
    padding: var(--sp-4);
    background: color-mix(in srgb, var(--bg-base) 72%, transparent);
  }

  .dialog {
    display: grid;
    gap: var(--sp-3);
    width: min(400px, 100%);
    padding: var(--sp-5);
    border: var(--border-strong);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    box-shadow: var(--shadow-overlay);
  }

  h2 {
    margin: 0;
    font-size: var(--fs-section);
  }

  dl {
    display: grid;
    grid-template-columns: auto 1fr;
    gap: var(--sp-2) var(--sp-4);
    margin: 0;
    align-items: center;
  }

  dd {
    margin: 0;
    color: var(--fg-secondary);
  }

  kbd {
    padding: 2px var(--sp-2);
    border: var(--border-strong);
    border-radius: var(--radius-sm);
    background: var(--bg-sunken);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
  }

  .note {
    margin: 0;
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  .close {
    justify-self: end;
    min-height: var(--ctl-md);
    padding: 0 var(--sp-4);
    border: 1px solid var(--hairline-strong);
    border-radius: var(--radius-input);
    background: var(--bg-raised);
    color: var(--fg-primary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    cursor: pointer;
  }

  .close:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }
</style>
