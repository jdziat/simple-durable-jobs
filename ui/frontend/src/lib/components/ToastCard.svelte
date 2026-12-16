<script lang="ts">
  import type { ToastKind } from '../stores/toast.svelte'

  let {
    kind,
    msg,
    onUndo,
    onDismiss,
  }: {
    kind: ToastKind
    msg: string
    onUndo?: () => void
    onDismiss: () => void
  } = $props()
</script>

<!-- Errors interrupt (alert/assertive); ok and info wait their turn (status/polite). -->
<div class="toast toast-{kind}" role={kind === 'err' ? 'alert' : 'status'} aria-live={kind === 'err' ? 'assertive' : 'polite'}>
  <span>{msg}</span>
  {#if onUndo}
    <button type="button" onclick={onUndo}>Undo</button>
  {/if}
  <button class="toast-close" type="button" aria-label={`Dismiss notification: ${msg}`} onclick={onDismiss}>×</button>
</div>

<style>
  .toast {
    display: grid;
    grid-template-columns: minmax(0, 1fr) auto auto;
    align-items: center;
    gap: var(--sp-2);
    padding: var(--sp-3);
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    color: var(--fg-primary);
    box-shadow: var(--elev-3);
    pointer-events: auto;
    animation: toastIn var(--dur-quick) var(--ease) both;
  }

  .toast-ok {
    border-color: var(--sig-ok);
  }

  .toast-err {
    border-color: var(--sig-danger);
  }

  .toast-info {
    border-color: var(--accent);
  }

  span {
    min-width: 0;
  }

  button {
    min-height: var(--ctl-sm);
    padding: 0 var(--sp-2);
    border: var(--border);
    border-radius: var(--radius-input);
    background: var(--bg-sunken);
    color: var(--fg-primary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    cursor: pointer;
    transition: background var(--dur-instant) var(--ease), border-color var(--dur-instant) var(--ease);
  }

  button:hover {
    border-color: var(--hairline-strong);
    background: var(--hairline);
  }

  button:active {
    background: var(--hairline-strong);
  }

  button:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  .toast-close {
    width: var(--ctl-sm);
    padding: 0;
  }

  @keyframes toastIn {
    from { opacity: 0; transform: translateY(calc(-1 * var(--sp-2))); }
    to { opacity: 1; transform: translateY(0); }
  }
</style>
