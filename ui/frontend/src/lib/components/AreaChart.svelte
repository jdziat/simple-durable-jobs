<script lang="ts">
  import EmptyState from './EmptyState.svelte'

  let {
    completed,
    failed,
    period,
    labels,
    times,
  }: {
    completed: number[]
    failed: number[]
    period: '1h' | '24h' | '7d' | '30d'
    labels?: string[]
    // Bucket timestamps (ms) aligned with the series; drives compact axis labels.
    times?: number[]
  } = $props()

  // Width follows the container so SVG user units are CSS pixels; a viewBox
  // that scaled would shrink the 11px axis text with the card.
  let measured = $state(0)
  let width = $derived(Math.max(measured || 760, 320))
  const height = 260
  const right = 16
  const top = 18
  const bottom = 46
  let count = $derived(Math.max(completed.length, failed.length))
  let values = $derived(Array.from({ length: count }, (_, index) => ({
    completed: completed[index] ?? 0,
    failed: failed[index] ?? 0,
    label: labels?.[index] ?? bucketLabel(index, count, period),
  })))
  let maxValue = $derived(Math.max(0, ...values.map(v => Math.max(v.completed, v.failed))))
  let step = $derived(niceStep(maxValue / 5))
  let yMax = $derived(Math.max(1, Math.ceil(maxValue / step) * step))
  let ticks = $derived(niceTicks(yMax, step))
  // Left gutter grows with the widest tick label (monospace ~7px/char) so large counts are never clipped.
  let left = $derived(Math.max(44, 14 + 7 * Math.max(...ticks.map(t => fmtTick(t).length))))
  let empty = $derived(count === 0 || values.every(v => v.completed === 0 && v.failed === 0))

  // Smallest 1/2/5 x 10^n step that is at least `raw`, floored at 1 job.
  function niceStep(raw: number): number {
    if (raw <= 1) return 1
    const pow = Math.pow(10, Math.floor(Math.log10(raw)))
    const norm = raw / pow
    const nice = norm <= 1 ? 1 : norm <= 2 ? 2 : norm <= 5 ? 5 : 10
    return nice * pow
  }

  function fmtTick(n: number): string {
    if (n >= 1_000_000) return `${+(n / 1_000_000).toFixed(1)}M`
    if (n >= 10_000) return `${+(n / 1000).toFixed(1)}k`
    return String(n)
  }

  function niceTicks(max: number, stepSize: number): number[] {
    const result: number[] = []
    for (let n = 0; n <= max + stepSize / 2; n += stepSize) result.push(n)
    return result
  }

  function bucketLabel(index: number, total: number, p: '1h' | '24h' | '7d' | '30d'): string {
    const span = p === '1h' ? 3600000 : p === '24h' ? 86400000 : p === '7d' ? 604800000 : 2592000000
    const date = new Date(Date.now() - span + (total <= 1 ? span : (index / (total - 1)) * span))
    return new Intl.DateTimeFormat(undefined, { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', timeZoneName: 'short' }).format(date)
  }

  // Axis-label tiers, longest first: full (the table label), compact (no zone or
  // year; time-only for <=24h, "Dec 3" for longer), tiny (hour only / "12/3").
  const timeOnly = new Intl.DateTimeFormat(undefined, { hour: 'numeric', minute: '2-digit' })
  const hourOnly = new Intl.DateTimeFormat(undefined, { hour: 'numeric' })
  const dayLong = new Intl.DateTimeFormat(undefined, { month: 'short', day: 'numeric' })
  const dayShort = new Intl.DateTimeFormat(undefined, { month: 'numeric', day: 'numeric' })

  function tiers(index: number): string[] {
    const full = values[index]?.label ?? ''
    const t = times?.[index]
    const date = t !== undefined ? new Date(t) : new Date(Date.now() - spanMs + (count <= 1 ? spanMs : (index / (count - 1)) * spanMs))
    if (period === '1h') return [full, timeOnly.format(date), hourOnly.format(date)]
    if (period === '24h') {
      // A 24h window starts and ends at the same clock time, so the first label
      // carries its day ("Dec 3 5:00 PM") unless it falls on the last bucket's day.
      const lastT = times?.[count - 1]
      const last = lastT !== undefined ? new Date(lastT) : new Date()
      const sameDay = index === count - 1 || date.toDateString() === last.toDateString()
      return sameDay
        ? [full, timeOnly.format(date), hourOnly.format(date)]
        : [full, `${dayLong.format(date)} ${timeOnly.format(date)}`, `${dayShort.format(date)} ${hourOnly.format(date)}`]
    }
    return [full, dayLong.format(date), dayShort.format(date)]
  }

  const charWidth = 6.8
  const minGap = 14
  let spanMs = $derived(period === '1h' ? 3600000 : period === '24h' ? 86400000 : period === '7d' ? 604800000 : 2592000000)
  let compact = $derived(width < 640)
  let axis = $derived.by(() => {
    if (count === 0) return { start: '', end: '' }
    // A one-hour window reads in minutes from the present: "58 min ago ... now", not two clock times that
    // have to be subtracted from the header's clock.
    if (period === '1h' && times && times.length > 1) {
      const span = Math.max(1, Math.round((times[times.length - 1] - times[0]) / 60_000))
      return { start: `${span} min ago`, end: 'now' }
    }
    const room = width - left - right
    const start = tiers(0)
    const end = tiers(count - 1)
    const first = compact ? 1 : 0
    const fits = (a: string, b: string) => (a.length + b.length) * charWidth + minGap <= room
    for (let i = first; i < 3; i++) {
      if (fits(start[i], end[i])) return { start: start[i], end: end[i] }
    }
    // Even the tiniest pair collides: keep the start, drop the end text.
    return { start: start[2], end: '' }
  })

  function x(index: number): number {
    if (count <= 1) return left + (width - left - right) / 2
    return left + (index / (count - 1)) * (width - left - right)
  }

  function y(value: number): number {
    return height - bottom - (value / yMax) * (height - top - bottom)
  }

  function linePath(key: 'completed' | 'failed'): string {
    if (count === 0) return ''
    if (count === 1) return `M ${left} ${y(values[0][key])} L ${width - right} ${y(values[0][key])}`
    return values.map((value, index) => `${index === 0 ? 'M' : 'L'} ${x(index)} ${y(value[key])}`).join(' ')
  }

  function areaPath(key: 'completed' | 'failed'): string {
    if (count === 0) return ''
    const base = y(0)
    if (count === 1) return `M ${left} ${base} L ${left} ${y(values[0][key])} L ${width - right} ${y(values[0][key])} L ${width - right} ${base} Z`
    return `${linePath(key)} L ${x(count - 1)} ${base} L ${x(0)} ${base} Z`
  }
</script>

<div class="area-chart" bind:clientWidth={measured}>
  {#if empty}
    <EmptyState icon="dashboard" title="No throughput yet" hint={`No completed or failed jobs in the last ${period}.`} />
  {:else}
  <svg viewBox={`0 0 ${width} ${height}`} {width} {height} role="img" aria-label={`Completed and failed jobs over ${period}`}>
    {#each ticks as tick}
      <line class="grid" x1={left} x2={width - right} y1={y(tick)} y2={y(tick)} />
      <text class="tick" x={left - 8} y={y(tick)}>{fmtTick(tick)}</text>
    {/each}
    <path class="completed-area" d={areaPath('completed')} />
    <path class="failed-area" d={areaPath('failed')} />
    <path class="completed-line" d={linePath('completed')} />
    <path class="failed-line" d={linePath('failed')} />
    {#if count === 1}
      <circle class="completed-dot" cx={x(0)} cy={y(values[0].completed)} r="3" />
      <circle class="failed-dot" cx={x(0)} cy={y(values[0].failed)} r="3" />
    {/if}
    {#if count > 1}
      <!-- The right edge IS the present: a marker says so, so a spike left of it reads as history, not as now. -->
      <line class="now-line" x1={x(count - 1)} x2={x(count - 1)} y1={top} y2={height - bottom} aria-hidden="true" />
      <text class="now-label" x={x(count - 1) - 4} y={top + 10} text-anchor="end" aria-hidden="true">now</text>
    {/if}
    {#if values.length > 0}
      <text class="axis-label" x={left} y={height - 14}>{axis.start}</text>
      {#if axis.end}<text class="axis-label end" x={width - right} y={height - 14}>{axis.end}</text>{/if}
    {/if}
  </svg>
  {/if}
  <div class="legend">
    <span class="legend-item">
      <span class="swatch swatch-completed" aria-hidden="true"></span>
      Completed
    </span>
    <span class="legend-item">
      <span class="swatch swatch-failed" aria-hidden="true"></span>
      Failed
    </span>
  </div>
  {#if !empty}
  <!-- The wrapper is what is visually hidden: a TABLE ignores the 1px box, so on the table itself it stayed
       ~1300px tall and stretched the page by that much below the last section. -->
  <div class="visually-hidden">
  <table>
    <caption>Chart data</caption>
    <thead><tr><th>time</th><th>completed</th><th>failed</th></tr></thead>
    <tbody>
      {#each values as row}
        <tr><td>{row.label}</td><td>{row.completed}</td><td>{row.failed}</td></tr>
      {/each}
    </tbody>
  </table>
  </div>
  {/if}
</div>

<style>
  .area-chart {
    display: grid;
    gap: var(--sp-2);
    color: var(--fg-secondary);
  }

  svg {
    width: 100%;
    min-height: 220px;
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    box-shadow: inset 0 1px 0 var(--inset-sheen);
  }

  .now-line {
    stroke: var(--fg-muted);
    stroke-width: 1;
    stroke-dasharray: 3 3;
  }

  .now-label {
    fill: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-micro);
  }

  .grid {
    stroke: var(--hairline);
    stroke-width: 1;
  }

  .tick,
  .axis-label {
    fill: var(--fg-secondary);
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-micro);
    font-feature-settings: var(--num);
  }

  .tick {
    text-anchor: end;
    dominant-baseline: central;
  }

  .end {
    text-anchor: end;
  }

  .completed-area {
    fill: var(--chart-fill-completed);
  }

  .failed-area {
    fill: var(--chart-fill-failed);
  }

  .completed-line,
  .failed-line {
    fill: none;
  }

  .completed-line {
    stroke: var(--sig-ok);
    stroke-width: 1.5;
  }

  .completed-dot {
    stroke: var(--sig-ok);
    fill: var(--sig-ok);
  }

  /* Failures are the signal: heavier stroke, stronger fill. */
  .failed-line {
    stroke: var(--sig-danger);
    stroke-width: 2.5;
  }

  .failed-dot {
    stroke: var(--sig-danger);
    fill: var(--sig-danger);
  }

  /* WCAG 1.4.1: the failed series is also dashed so completed vs failed is
     distinguishable without relying on the green/red color difference. */
  .failed-line {
    stroke-dasharray: 5 3;
  }

  .legend {
    display: flex;
    gap: var(--sp-4);
    justify-content: center;
    font-family: var(--font-mono);
    font-size: var(--fs-micro);
    color: var(--fg-secondary);
  }

  .legend-item {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-2);
  }

  /* CSS-drawn line swatches (a bordered span, NOT an <svg>) so the chart keeps a
     single <svg> for `.area-chart svg` selectors, and they don't reuse the
     .completed-line/.failed-line classes the chart paths own. Solid vs dashed
     mirrors the chart so the legend itself carries the non-color cue. */
  .swatch {
    display: inline-block;
    width: 24px;
    height: 0;
  }

  .swatch-completed {
    border-top: 2px solid var(--sig-ok);
  }

  .swatch-failed {
    border-top: 2px dashed var(--sig-danger);
  }
</style>
