<script lang="ts">
  // A small action menu behind one trigger. The menu is position:fixed so a table's scroll box can
  // never clip it, and it stays a DOM child of its trigger's wrapper so row-scoped selectors and the
  // focus order hold. Items are plain data; the owner decides what each one does.
  export interface MenuItem {
    id: string
    label: string
    /** Destructive: drawn in the danger colour, but only inside the open menu, never at rest. */
    danger?: boolean
    disabled?: boolean
    /** Why the item is disabled; shown as its tooltip. */
    hint?: string
    class?: string
  }

  let {
    label,
    items,
    onSelect,
    class: className = '',
  }: {
    /** Accessible name of the trigger, e.g. "More actions for queue emails". */
    label: string
    items: MenuItem[]
    onSelect: (id: string) => void
    class?: string
  } = $props()

  let open = $state(false)
  let wrap = $state<HTMLElement>()
  let trigger = $state<HTMLButtonElement>()
  let menu = $state<HTMLElement>()
  let place = $state({ top: 0, right: 0, up: false })

  function toggle() {
    if (open) return close()
    const box = trigger?.getBoundingClientRect()
    if (box) {
      const up = box.bottom + 40 * items.length + 16 > window.innerHeight
      place = { top: up ? box.top : box.bottom, right: Math.max(8, window.innerWidth - box.right), up }
    }
    open = true
    // The first enabled item takes focus once the menu exists.
    queueMicrotask(() => enabled()[0]?.focus())
  }

  function close(refocus = false) {
    open = false
    if (refocus) trigger?.focus()
  }

  function enabled(): HTMLElement[] {
    return Array.from(menu?.querySelectorAll<HTMLElement>('[role="menuitem"]:not(:disabled)') ?? [])
  }

  function move(delta: number) {
    const list = enabled()
    if (list.length === 0) return
    const at = list.indexOf(document.activeElement as HTMLElement)
    list[(at + delta + list.length) % list.length].focus()
  }

  function keydown(event: KeyboardEvent) {
    if (!open) return
    if (event.key === 'Escape') {
      event.preventDefault()
      event.stopPropagation()
      close(true)
    } else if (event.key === 'ArrowDown') {
      event.preventDefault()
      move(1)
    } else if (event.key === 'ArrowUp') {
      event.preventDefault()
      move(-1)
    } else if (event.key === 'Home' || event.key === 'End') {
      event.preventDefault()
      const list = enabled()
      list[event.key === 'Home' ? 0 : list.length - 1]?.focus()
    } else if (event.key === 'Tab') {
      close()
    }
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
</script>

<div class={`overflow ${className}`} bind:this={wrap} role="presentation" onkeydown={keydown}>
  <button
    bind:this={trigger}
    type="button"
    class="overflow-trigger"
    aria-label={label}
    aria-haspopup="menu"
    aria-expanded={open}
    onclick={toggle}
  ><span aria-hidden="true">•••</span></button>
  {#if open}
    <div
      bind:this={menu}
      class="overflow-menu"
      role="menu"
      aria-label={label}
      style:top={place.up ? 'auto' : `${place.top + 4}px`}
      style:bottom={place.up ? `${window.innerHeight - place.top + 4}px` : 'auto'}
      style:right={`${place.right}px`}
    >
      {#each items as item (item.id)}
        <button
          type="button"
          role="menuitem"
          class={`menu-item ${item.class ?? ''}`}
          class:danger={item.danger}
          disabled={item.disabled}
          title={item.hint}
          onclick={() => { close(); onSelect(item.id) }}
        >{item.label}</button>
      {/each}
    </div>
  {/if}
</div>

<style>
  .overflow {
    position: relative;
    display: inline-flex;
  }

  .overflow-trigger {
    min-width: var(--ctl-md);
    min-height: var(--ctl-md);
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
    min-width: 168px;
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
    white-space: nowrap;
    cursor: pointer;
  }

  .menu-item:hover:not(:disabled) {
    background: var(--bg-sunken);
  }

  .menu-item:disabled {
    cursor: not-allowed;
    opacity: var(--opacity-disabled);
  }

  /* Neutral at rest; danger shows only once the reader has opened the menu and is looking at it. */
  .menu-item.danger {
    color: var(--sig-danger);
  }

  .menu-item.danger:hover:not(:disabled) {
    background: var(--sig-danger-bg);
  }

  @media (max-width: 639px), (pointer: coarse) {
    .overflow-trigger,
    .menu-item {
      min-height: var(--ctl-touch);
      min-width: var(--ctl-touch);
    }
  }
</style>
