<script lang="ts">
  // A stacked bar of one queue's status counts: a snapshot of how its jobs divide, not a time series.
  // Each segment is a share of the total; the whole bar has one accessible name that lists every count.
  import { statusToken } from '../status'
  import type { MixSegment } from '../queuesModel'

  let { segments, label }: { segments: MixSegment[]; label: string } = $props()
</script>

<span class="mix-bar" role="img" aria-label={`Mix: ${label}`} title={label}>
  {#each segments as segment (segment.id)}
    <span
      class="seg"
      class:hatch={segment.id === 'failed'}
      style:flex={`${segment.count} 1 0`}
      style:background={statusToken(segment.id).color}
    ></span>
  {/each}
</span>

<style>
  .mix-bar {
    display: flex;
    gap: 1px;
    width: 100%;
    min-width: 72px;
    height: 8px;
    overflow: hidden;
    border: var(--border);
    border-radius: var(--radius-chip);
    background: var(--bg-sunken);
  }

  /* A real count is never thinner than 3px, so one failed job among thousands is still there. */
  .seg {
    min-width: 3px;
  }

  /* Failure carries a pattern as well as red, so it reads without colour. */
  .hatch {
    background-image: repeating-linear-gradient(135deg, transparent 0 3px, color-mix(in srgb, var(--bg-base) 55%, transparent) 3px 5px);
  }
</style>
