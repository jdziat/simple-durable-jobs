<script lang="ts">
  import Button from '../../lib/components/Button.svelte'
  import OverflowMenu, { type MenuItem } from '../../lib/components/OverflowMenu.svelte'
  import { retryAllAvailability, type QueueRow } from '../../lib/queuesModel'
  import type { QueuesPage } from './queuesPage.svelte'

  let { page, queue }: { page: QueuesPage; queue: QueueRow } = $props()

  let busy = $derived(page.isBusy(queue.name))

  // One primary action (pause or resume). Everything that deletes or replays work lives in the menu,
  // and the menu is neutral at rest: red appears only inside the open menu and the confirm dialog.
  let items = $derived.by<MenuItem[]>(() => {
    const list: MenuItem[] = []
    if (queue.failed > 0) {
      const retry = retryAllAvailability(queue.failed)
      list.push({ id: 'retry', label: `Retry failed (${queue.failed.toLocaleString('en-US')})`, class: 'btn-retry-failed', disabled: !retry.ok, hint: retry.ok ? undefined : retry.reason })
      list.push({ id: 'purge-failed', label: 'Purge failed', class: 'btn-purge', danger: true })
    }
    if (queue.completed > 0) list.push({ id: 'purge-completed', label: 'Purge completed', class: 'btn-purge-secondary', danger: true })
    return list
  })

  function select(id: string) {
    if (id === 'retry') void page.startRetry(queue)
    else if (id === 'purge-failed') page.openPurge(queue, 'failed')
    else if (id === 'purge-completed') page.openPurge(queue, 'completed')
  }
</script>

<div class="actions">
  <Button
    variant="secondary"
    size="sm"
    touch
    class={queue.isPaused ? 'btn-resume-queue' : 'btn-pause-queue'}
    disabled={busy}
    ariaLabel={`${queue.isPaused ? 'Resume' : 'Pause'} queue ${queue.name}`}
    onclick={() => void page.setPaused(queue.name, !queue.isPaused)}
  >{queue.isPaused ? 'Resume' : 'Pause'}</Button>
  {#if items.length > 0}
    <OverflowMenu label={`More actions for queue ${queue.name}`} {items} onSelect={select} />
  {:else}
    <span class="menu-gap" aria-hidden="true"></span>
  {/if}
</div>

<style>
  .actions {
    display: inline-flex;
    align-items: center;
    justify-content: flex-end;
    gap: var(--sp-1);
  }

  /* Keeps the primary button in the same place on a row that has nothing to put in the menu. */
  .menu-gap {
    width: var(--ctl-md);
    height: var(--ctl-md);
  }

  @media (max-width: 639px), (pointer: coarse) {
    .menu-gap {
      width: var(--ctl-touch);
    }
  }
</style>
