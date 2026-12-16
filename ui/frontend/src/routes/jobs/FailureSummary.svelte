<script lang="ts">
  import { groupFailures } from '../../lib/jobsBulk'
  import type { JobsPageController } from './jobsPage.svelte'

  let { page }: { page: JobsPageController } = $props()

  let failedView = $derived(['failed', 'attention', 'dead-lettered'].includes(page.filter.status))
  let groups = $derived(failedView && !page.filter.type ? groupFailures(page.jobs, 3) : [])
</script>

{#if groups.length > 0}
  <div class="summary" role="group" aria-label="Most common failures on this page" data-testid="failure-summary">
    <span class="lead">On this page:</span>
    {#each groups as group (group.type)}
      <button type="button" class="ctl group" title={`Show only ${group.type}`} onclick={() => page.update({ type: group.type }, 'push')}>{group.type} ×{group.count}</button>
    {/each}
  </div>
{/if}

<style>
  .summary {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--sp-2);
    font-size: var(--fs-label);
  }

  .lead {
    color: var(--fg-secondary);
  }

  .group {
    min-height: 28px;
    max-width: 100%;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  @media (max-width: 639px) {
    .group {
      min-height: var(--ctl-touch);
    }
  }
</style>
