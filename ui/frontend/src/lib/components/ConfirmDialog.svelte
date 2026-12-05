<script module lang="ts">
  export { isArmed } from '../confirm'
</script>

<script lang="ts">
  import { onDestroy, onMount, type Snippet } from 'svelte'
  import { isArmed } from '../confirm'
  import Button from './Button.svelte'

  let {
    title,
    body,
    blastRadius,
    confirmWord,
    confirmLabel,
    onConfirm,
    onCancel,
    busy = false,
    disabled = false,
    hideConfirm = false,
    tone = 'danger',
    scope,
    children,
  }: {
    title: string
    body: string
    blastRadius?: string
    confirmWord?: string
    confirmLabel: string
    onConfirm: () => void
    onCancel: () => void
    /** The confirmed action is running: both buttons wait, and the confirm shows progress. */
    busy?: boolean
    /** Extra reason the confirm cannot be pressed yet (beyond the typed word). */
    disabled?: boolean
    /** Nothing to confirm (e.g. nothing to delete): no typed field and no red button, only Cancel. */
    hideConfirm?: boolean
    /** 'neutral' for an act that destroys nothing (a requeue): the normal primary button and no red box. */
    tone?: 'danger' | 'neutral'
    /** One neutral line saying what the act touches, when there is no red blast-radius box. */
    scope?: string
    /** Scope and options for this action, between the explanation and the typed word. */
    children?: Snippet
  } = $props()

  let typed = $state('')
  let dialog = $state<HTMLDivElement>()
  let input = $state<HTMLInputElement>()
  let previousFocus: HTMLElement | null = null
  let armed = $derived(isArmed(typed, confirmWord))

  function focusables(): HTMLElement[] {
    return Array.from(dialog?.querySelectorAll<HTMLElement>('button, input, [href], [tabindex]:not([tabindex="-1"])') ?? []).filter(el => !el.hasAttribute('disabled'))
  }

  function cancel() {
    onCancel()
  }

  function confirm() {
    if (!armed || disabled || busy) return
    onConfirm()
  }

  function keydown(event: KeyboardEvent) {
    if (busy) {
      // The action is running: Escape must not close the dialog under it, and with both buttons
      // disabled there is nothing to Tab to, so focus stays on the dialog itself.
      if (event.key === 'Escape' || event.key === 'Tab') {
        event.preventDefault()
        event.stopPropagation()
        dialog?.focus()
      }
      return
    }
    if (event.key === 'Escape') {
      event.preventDefault()
      cancel()
      return
    }
    if (event.key !== 'Tab') return
    const items = focusables()
    if (items.length === 0) return
    const first = items[0]
    const last = items[items.length - 1]
    if (event.shiftKey && document.activeElement === first) {
      event.preventDefault()
      last.focus()
    } else if (!event.shiftKey && document.activeElement === last) {
      event.preventDefault()
      first.focus()
    }
  }

  // When the call starts, the focused button becomes disabled and focus would fall to <body>.
  $effect(() => {
    if (busy) dialog?.focus()
  })

  onMount(() => {
    previousFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null
    // Focus is inside the dialog from the first moment, so Escape and Tab work at once; the field or
    // first button takes it a tick later. (Until then focus would still be on the button that opened
    // the dialog, outside it, and Escape would go nowhere.)
    dialog?.focus()
    setTimeout(() => (confirmWord ? input?.focus() : focusables()[0]?.focus()), 0)
  })

  onDestroy(() => {
    previousFocus?.focus()
  })
</script>

<div class="dialog-backdrop" role="presentation" onkeydown={keydown}>
  <div bind:this={dialog} class="confirm-dialog" role="dialog" aria-modal="true" aria-labelledby="confirm-title" tabindex="-1">
    <h2 id="confirm-title">{title}</h2>
    <p>{body}</p>
    {@render children?.()}
    {#if scope}
      <p class="scope">{scope}</p>
    {/if}
    {#if blastRadius}
      <div class="blast-radius">{blastRadius}</div>
    {/if}
    {#if confirmWord && !hideConfirm}
      <label>
        <span>Type <strong>{confirmWord}</strong> to confirm</span>
        <input bind:this={input} bind:value={typed} autocomplete="off" />
      </label>
    {/if}
    <div class="dialog-actions">
      <Button variant="ghost" disabled={busy} onclick={cancel}>Cancel</Button>
      {#if !hideConfirm}
        <Button
          variant={tone === 'neutral' ? 'primary' : 'destructive'}
          class={armed && !disabled && tone === 'danger' ? 'confirm-go solid' : 'confirm-go'}
          loading={busy}
          disabled={!armed || disabled}
          onclick={confirm}
        >{busy ? 'Working…' : confirmLabel}</Button>
      {/if}
    </div>
  </div>
</div>

<style>
  .dialog-backdrop {
    position: fixed;
    inset: 0;
    z-index: 70;
    display: grid;
    place-items: center;
    padding: var(--sp-4);
    background: color-mix(in srgb, var(--bg-base) 72%, transparent);
  }

  .confirm-dialog:focus {
    outline: none;
  }

  .confirm-dialog {
    display: grid;
    gap: var(--sp-4);
    width: min(520px, 100%);
    padding: var(--sp-6);
    border: var(--border-strong);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    box-shadow: var(--shadow-overlay);
    animation: dialogIn var(--dur-quick) var(--ease) both;
  }

  h2 {
    font-size: var(--fs-title);
    line-height: var(--lh-dense);
  }

  p,
  label span {
    color: var(--fg-secondary);
  }

  .scope {
    color: var(--fg-primary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    overflow-wrap: anywhere;
  }

  .blast-radius {
    padding: var(--sp-3);
    border: 1px solid var(--sig-danger);
    border-radius: var(--radius-input);
    background: var(--sig-danger-bg);
    color: var(--sig-danger);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
  }

  label {
    display: grid;
    gap: var(--sp-2);
  }

  input {
    min-height: 34px;
    padding: 0 var(--sp-3);
    border: var(--border);
    border-radius: var(--radius-input);
    background: var(--bg-sunken);
    color: var(--fg-primary);
    font-family: var(--font-mono);
  }

  /* Armed = solid danger fill (text is the page surface: 4.5:1 on --sig-danger in both themes,
     asserted by scripts/contrast-check.mjs). Not armed keeps the tinted, dimmed look, so the
     two states cannot be confused. */
  .dialog-actions :global(.confirm-go.solid) {
    border-color: var(--sig-danger);
    background: var(--sig-danger);
    color: var(--bg-raised);
    font-weight: var(--fw-head);
    opacity: 1;
  }

  .dialog-actions :global(.confirm-go.solid:hover:not(:disabled)) {
    background: color-mix(in srgb, var(--sig-danger) 88%, var(--fg-primary));
    color: var(--bg-raised);
    box-shadow: none;
  }

  .dialog-actions {
    display: flex;
    justify-content: flex-end;
    gap: var(--sp-2);
  }

  @keyframes dialogIn {
    from { opacity: 0; transform: translateY(var(--sp-2)); }
    to { opacity: 1; transform: translateY(0); }
  }
</style>
