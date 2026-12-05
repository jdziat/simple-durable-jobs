<script lang="ts">
  import Button from '../../lib/components/Button.svelte'
  import { overflowActions, primaryAction, selectLabel, idLabel, type JobItem, type RowAction } from '../../lib/jobsRows'

  let { job, onAction }: { job: JobItem; onAction: (action: RowAction, job: JobItem) => void } = $props()

  const PRIMARY_LABEL: Record<string, string> = { requeue: 'Requeue', retry: 'Retry', pause: 'Pause', resume: 'Resume' }
  const MENU_LABEL: Record<string, string> = { cancel: 'Cancel', delete: 'Delete' }

  let primary = $derived(primaryAction(job))
  let menu = $derived(overflowActions(job))
  let open = $state(false)
  let trigger = $state<HTMLButtonElement>()
  let place = $state({ top: 0, right: 0, up: false })

  // The menu is position:fixed so the table's scroll box can never clip it; it
  // stays a DOM child of its row, so row-scoped selectors and focus order hold.
  function toggle() {
    if (open) return close()
    const box = trigger?.getBoundingClientRect()
    if (box) {
      const up = box.bottom + 100 > window.innerHeight
      place = { top: up ? box.top : box.bottom, right: Math.max(8, window.innerWidth - box.right), up }
    }
    open = true
  }

  function close(refocus = false) {
    open = false
    if (refocus) trigger?.focus()
  }

  $effect(() => {
    if (!open) return
    // A scrolled page would leave a fixed menu floating over the wrong row.
    const away = () => close()
    const outside = (event: PointerEvent) => {
      if (event.target instanceof Node && !wrap?.contains(event.target)) close()
    }
    window.addEventListener('scroll', away, true)
    window.addEventListener('resize', away)
    window.addEventListener('pointerdown', outside)
    return () => {
      window.removeEventListener('scroll', away, true)
      window.removeEventListener('resize', away)
      window.removeEventListener('pointerdown', outside)
    }
  })

  let wrap = $state<HTMLElement>()
  let name = $derived(`${job.type || 'job'} ${idLabel(job.id)}`)
</script>

<div class="actions" bind:this={wrap}>
  {#if primary}
    <Button
      variant="secondary"
      size="sm"
      class={`btn-${primary}`}
      onclick={() => onAction(primary, job)}
    >{PRIMARY_LABEL[primary]}<span class="visually-hidden"> {name}</span></Button>
  {/if}
  <div
    class="overflow"
    role="presentation"
    onkeydown={(event) => { if (event.key === 'Escape' && open) { event.stopPropagation(); close(true) } }}
    onfocusout={(event) => {
      const next = event.relatedTarget
      if (open && (!(next instanceof Node) || !event.currentTarget.contains(next))) close()
    }}
  >
    <button
      bind:this={trigger}
      type="button"
      class="overflow-trigger"
      aria-label={`More actions for ${name}`}
      aria-haspopup="true"
      aria-expanded={open}
      onclick={toggle}
    ><span aria-hidden="true">•••</span></button>
    {#if open}
      <div class="overflow-menu" style:top={place.up ? 'auto' : `${place.top + 4}px`} style:bottom={place.up ? `${window.innerHeight - place.top + 4}px` : 'auto'} style:right={`${place.right}px`}>
        {#each menu as action (action)}
          <button
            type="button"
            class={`menu-item btn-${action}`}
            class:danger={action === 'delete' || action === 'cancel'}
            onclick={() => { close(); onAction(action, job) }}
          >{MENU_LABEL[action]}<span class="visually-hidden"> {name}</span></button>
        {/each}
      </div>
    {/if}
  </div>
</div>

<style>
  .actions {
    display: inline-flex;
    align-items: center;
    justify-content: flex-end;
    gap: var(--sp-2);
  }

  .overflow {
    position: relative;
  }

  /* 28px square: the ctl-sm height every other row control uses. */
  .overflow-trigger {
    min-width: var(--ctl-sm);
    min-height: var(--ctl-sm);
    border: 1px solid transparent;
    border-radius: var(--radius-input);
    background: transparent;
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    letter-spacing: -0.1em;
    cursor: pointer;
  }

  .overflow-trigger:hover,
  .overflow-trigger[aria-expanded='true'] {
    border-color: var(--hairline-strong);
    background: var(--bg-sunken);
    color: var(--fg-primary);
  }

  .overflow-trigger:focus-visible,
  .menu-item:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  .overflow-menu {
    position: fixed;
    z-index: 60;
    display: grid;
    min-width: 132px;
    padding: var(--sp-1);
    border: var(--border-strong);
    border-radius: var(--radius-input);
    background: var(--bg-raised);
    box-shadow: var(--shadow-overlay);
  }

  .menu-item {
    min-height: var(--ctl-md);
    padding: 0 var(--sp-3);
    border: 0;
    border-radius: var(--radius-input);
    background: transparent;
    color: var(--fg-primary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    text-align: left;
    cursor: pointer;
  }

  .menu-item:hover {
    background: var(--bg-sunken);
  }

  .menu-item.danger {
    color: var(--sig-danger);
  }

  .menu-item.danger:hover {
    background: var(--sig-danger-bg);
  }

  /* Phones: every control in the row is a 44px target. */
  @media (max-width: 639px), (pointer: coarse) {
    .overflow-trigger,
    .menu-item {
      min-height: var(--ctl-touch);
      min-width: var(--ctl-touch);
    }

    .actions :global(.btn) {
      min-height: var(--ctl-touch);
      padding: 0 var(--sp-4);
    }
  }
</style>
