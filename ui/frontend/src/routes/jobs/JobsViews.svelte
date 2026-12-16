<script lang="ts">
  import type { JobsPageController } from './jobsPage.svelte'
  import type { JobsView } from '../../lib/savedViews'

  let { page, alignEnd = false }: { page: JobsPageController; /** Open the panel leftwards from the trigger (the trigger sits at the right edge). */ alignEnd?: boolean } = $props()

  let open = $state(false)
  let name = $state('')
  let root = $state<HTMLElement>()
  let trigger = $state<HTMLButtonElement>()

  function pick(view: JobsView) {
    open = false
    page.applyView(view)
  }

  function save(event: SubmitEvent) {
    event.preventDefault()
    if (!name.trim()) return
    page.saveCurrentView(name)
    name = ''
  }

  function close(refocus: boolean) {
    open = false
    if (refocus) trigger?.focus()
  }
</script>

<div
  class="views"
  bind:this={root}
  role="presentation"
  onkeydown={(event) => { if (event.key === 'Escape' && open) { event.stopPropagation(); close(true) } }}
  onfocusout={(event) => {
    const next = event.relatedTarget
    if (open && next instanceof Node && !root?.contains(next)) open = false
  }}
>
  <button
    bind:this={trigger}
    type="button"
    class="ctl views-trigger"
    aria-haspopup="true"
    aria-expanded={open}
    aria-controls="jobs-views-panel"
    onclick={() => { open = !open }}
  >Views{#if page.views.length > 0}<span class="ctl-badge" aria-label={`${page.views.length} saved`}>{page.views.length}</span>{/if} <span aria-hidden="true">▾</span></button>
  {#if open}
    <div id="jobs-views-panel" class="panel" class:end={alignEnd} role="group" aria-label="Saved views">
      <!-- The quick views (Needs attention, Stuck pending, Running, All) live in the preset row. -->
      <p class="group-label">Saved views</p>
      {#each page.views as view (view.id)}
        <div class="saved">
          <button type="button" class="view-item" onclick={() => pick(view)}>{view.name}</button>
          <button type="button" class="remove" aria-label={`Delete saved view ${view.name}`} onclick={() => page.deleteView(view.id)}>×</button>
        </div>
      {:else}
        <p class="empty">None yet. Set filters, name them below, and save.</p>
      {/each}
      <form class="save" onsubmit={save}>
        <input
          class="save-name"
          type="text"
          maxlength="40"
          placeholder="Name this filter set"
          aria-label="Name for the saved view"
          bind:value={name}
        />
        <button type="submit" class="save-btn" disabled={!name.trim()}>Save</button>
      </form>
    </div>
  {/if}
</div>

<style>
  .views {
    position: relative;
  }

  .view-item:focus-visible,
  .remove:focus-visible,
  .save-name:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 1px;
  }

  .panel.end {
    right: 0;
    left: auto;
  }

  .panel {
    position: absolute;
    z-index: 40;
    top: calc(100% + var(--sp-1));
    left: 0;
    display: grid;
    gap: var(--sp-1);
    width: min(300px, calc(100vw - 2 * var(--sp-3)));
    padding: var(--sp-2);
    border: var(--border-strong);
    border-radius: var(--radius-input);
    background: var(--bg-raised);
    box-shadow: var(--shadow-overlay);
  }

  .empty {
    margin: var(--sp-1) var(--sp-2);
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  .group-label {
    margin: var(--sp-1) var(--sp-2) 0;
    color: var(--fg-secondary);
    font-size: var(--fs-micro);
    letter-spacing: 0.06em;
    text-transform: uppercase;
  }

  .view-item {
    flex: 1;
    min-height: var(--ctl-md);
    padding: 0 var(--sp-2);
    border: 0;
    border-radius: var(--radius-input);
    background: transparent;
    color: var(--fg-primary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    text-align: left;
    cursor: pointer;
  }

  .view-item:hover {
    background: var(--bg-sunken);
  }

  .saved {
    display: flex;
    align-items: center;
  }

  .remove {
    width: var(--ctl-md);
    height: var(--ctl-md);
    border: 0;
    border-radius: var(--radius-input);
    background: transparent;
    color: var(--fg-secondary);
    cursor: pointer;
  }

  .remove:hover {
    color: var(--sig-danger);
  }

  .save {
    display: flex;
    gap: var(--sp-2);
    margin-top: var(--sp-1);
    padding-top: var(--sp-2);
    border-top: var(--border);
  }

  .save-btn {
    min-height: var(--ctl-sm);
    padding: 0 var(--sp-3);
    border: 1px solid var(--hairline-strong);
    border-radius: var(--radius-input);
    background: var(--bg-raised);
    color: var(--fg-primary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    cursor: pointer;
  }

  .save-btn:disabled {
    cursor: not-allowed;
    opacity: var(--opacity-disabled);
  }

  .save-btn:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 1px;
  }

  .save-name {
    flex: 1;
    min-width: 0;
    min-height: var(--ctl-sm);
    padding: 0 var(--sp-2);
    border: 1px solid var(--input-border);
    border-radius: var(--radius-input);
    background: var(--input-bg);
    color: var(--text);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
  }
  /* On a phone the panel is a full-width sheet under the Filters row, never wider than the screen. */
  @media (max-width: 639px) {
    .views {
      position: static;
    }

    .panel {
      right: 0;
      left: 0;
      width: auto;
    }

    .view-item,
    .remove,
    .save-name,
    .save-btn {
      min-height: var(--ctl-touch);
    }
  }

</style>
