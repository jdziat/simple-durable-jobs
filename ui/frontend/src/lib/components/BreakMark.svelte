<script lang="ts">
  // The one mark for "this is cut short, not to scale": two slanted strokes. The waterfall draws it
  // on a bar, the stacked list, the lifecycle bar and the legend, so the key matches what it keys.
  let { size = 14 }: { size?: number } = $props()
</script>

<svg class="break-mark" width={size} height={size} viewBox="0 0 14 14" aria-hidden="true" focusable="false">
  <path d="M4 12.5 L7 1.5 M8 12.5 L11 1.5" />
</svg>

<style>
  .break-mark {
    display: inline-block;
    flex: 0 0 auto;
    vertical-align: middle;
    fill: none;
    stroke: currentColor;
    stroke-width: 1.75;
    stroke-linecap: round;
  }
</style>
