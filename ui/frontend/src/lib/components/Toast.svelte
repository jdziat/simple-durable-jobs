<script lang="ts">
  import { dismiss, toasts } from '../stores/toast.svelte'
  import ToastCard from './ToastCard.svelte'
</script>

<!-- No aria-live on the stack: each toast carries its own role/aria-live,
     and nested live regions double-announce on some screen readers. -->
<div class="toast-stack">
  {#each toasts.list as item (item.id)}
    <ToastCard
      kind={item.kind}
      msg={item.msg}
      onUndo={item.undo ? () => { item.undo?.(); dismiss(item.id) } : undefined}
      onDismiss={() => dismiss(item.id)}
    />
  {/each}
</div>

<style>
  .toast-stack {
    position: fixed;
    top: calc(var(--chrome-h) + var(--sp-4));
    right: var(--sp-4);
    z-index: 80;
    display: grid;
    gap: var(--sp-2);
    width: min(360px, calc(100vw - var(--sp-8)));
    pointer-events: none;
  }

  /* On phones the status strip sits under the ticker where the stack would land: put toasts
     above the bottom nav (and above a fixed bulk bar) instead. */
  @media (max-width: 767px) {
    .toast-stack {
      top: auto;
      right: var(--sp-3);
      bottom: calc(var(--chrome-h) + env(safe-area-inset-bottom, 0px) + 112px);
      left: var(--sp-3);
      width: auto;
    }
  }
</style>
