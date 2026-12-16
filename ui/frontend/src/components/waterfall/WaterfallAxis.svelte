<script lang="ts">
  import { AXIS_HEIGHT, type Scale, type Tick } from '../../lib/waterfall/geometry'

  let { scale, ticks, label }: { scale: Scale; ticks: Tick[]; label: string } = $props()
</script>

<svg width={scale.width} height={AXIS_HEIGHT} role="img" aria-label={label}>
  <line class="axis-line" x1={scale.left} y1={AXIS_HEIGHT - 6} x2={scale.plotEnd} y2={AXIS_HEIGHT - 6} />
  {#each ticks as tick (tick.time)}
    <g>
      <line class="tick-grid" x1={tick.x} y1={AXIS_HEIGHT - 6} x2={tick.x} y2={AXIS_HEIGHT} />
      <text class="tick-label" x={tick.x} y={AXIS_HEIGHT - 12} text-anchor="middle">{tick.label}</text>
    </g>
  {/each}
</svg>

<style>
  svg {
    display: block;
    overflow: visible;
  }

  .axis-line {
    stroke: var(--hairline);
    stroke-width: 1;
  }

  .tick-grid {
    stroke: var(--hairline-strong);
    stroke-width: 1;
  }

  .tick-label {
    fill: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-micro);
    font-feature-settings: var(--num);
  }
</style>
