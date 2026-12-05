<script lang="ts">
  import type { Health } from '../scheduledModel'

  // A shape per health, so it is never colour alone (the same rule StatusGlyph follows):
  // on track = tick in a circle, overdue = triangle with a bar, never fires = circle with a slash.
  let { health, size = 12 }: { health: Health; size?: number } = $props()
</script>

<svg class="glyph health-{health}" width={size} height={size} viewBox="0 0 12 12" aria-hidden="true" focusable="false">
  {#if health === 'ok'}
    <circle cx="6" cy="6" r="5.25" fill="currentColor" />
    <path d="M3.4 6.2 5.2 8l3.4-3.8" fill="none" stroke="var(--bg-raised)" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" />
  {:else if health === 'overdue'}
    <path d="M6 1.2 11.3 10.6H.7Z" fill="currentColor" stroke="currentColor" stroke-width="1" stroke-linejoin="round" />
    <path d="M6 4.6v2.6" stroke="var(--bg-raised)" stroke-width="1.4" stroke-linecap="round" />
  {:else}
    <circle cx="6" cy="6" r="5.25" fill="none" stroke="currentColor" stroke-width="1.5" />
    <path d="M2.6 9.4 9.4 2.6" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" />
  {/if}
</svg>

<style>
  .glyph {
    flex: none;
  }
</style>
