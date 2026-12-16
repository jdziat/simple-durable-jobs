<script lang="ts">
  import BreakMark from '../../lib/components/BreakMark.svelte'
  import StatusGlyph from '../../lib/components/StatusGlyph.svelte'

  // Each entry is a shape and a word, so the legend never relies on colour.
  const ITEMS = ['pending', 'running', 'completed', 'failed', 'cancelled', 'waiting']
</script>

<ul class="legend" aria-label="Status legend">
  {#each ITEMS as status (status)}
    <li class="legend-item">
      <StatusGlyph {status} />
      <span class="legend-label">{status}</span>
    </li>
  {/each}
  <!-- The same slanted mark the chart draws on a bar that is cut short. -->
  <li class="legend-item" data-testid="legend-break">
    <BreakMark size={12} />
    <span>cut short, not to scale</span>
  </li>
</ul>

<style>
  .legend {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--sp-2) var(--sp-3);
    margin: 0;
    padding: 0;
    list-style: none;
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    font-feature-settings: var(--num);
  }

  .legend-item {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-1);
  }

  .legend-label {
    text-transform: capitalize;
  }
</style>
