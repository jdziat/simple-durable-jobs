<script lang="ts">
  import { statusToken } from '../../lib/status'
  import {
    barCoords, formatDuration, jobDurationMs, markerShape, ongoingLayout, pendingMarkerX, noStartLabelX, BAR_HEIGHT, MARKER_HALF, NO_START_LABEL, ROW_HEIGHT,
    type Row, type Scale,
  } from '../../lib/waterfall/geometry'
  import WaterfallLabel from './WaterfallLabel.svelte'
  import type { Job, FanOut } from '../../lib/gen/jobs/v1/jobs_pb'

  let {
    row,
    index,
    scale,
    now,
    label,
    connector,
    selected,
    active,
    current,
    resolving,
    odd,
    onJobClick,
    onpick,
    onfocusrow,
  }: {
    row: Row<Job, FanOut>
    index: number
    scale: Scale
    now: number
    /** The row's whole meaning as one sentence, for assistive tech. */
    label: string
    /** Where this row's fan-out connector starts (a fan-out header or one of its children). */
    connector: number | undefined
    selected: boolean
    /** The roving tab stop. */
    active: boolean
    /** This row is the job the page is about. */
    current: boolean
    resolving: boolean
    odd: boolean
    onJobClick?: (jobId: string) => void
    onpick: (index: number) => void
    onfocusrow: (index: number) => void
  } = $props()

  const slug = (status: string) => (status || 'unknown').trim().toLowerCase().replace(/\s+/g, '-')

  let job = $derived(row.kind === 'fanout' ? null : row.job)
  let role = $derived(job ? `role-${statusToken(job.status).role}` : '')
  let c = $derived(job ? barCoords(job, scale, now) : null)
  let dur = $derived(job ? jobDurationMs(job, now) : null)
  let failed = $derived(job?.status === 'failed')
  let mid = ROW_HEIGHT / 2
  let shape = $derived(job ? markerShape(job.status) : 'diamond')
  // No start time means no time position: the marker is pinned to the track's left gutter, with a label.
  let mx = $derived(pendingMarkerX(scale))
  let labelX = $derived(noStartLabelX(scale, connector))
  let elapsed = $derived(dur !== null ? `${formatDuration(dur)} elapsed` : '')
  let ongoing = $derived(c && c.ongoing ? ongoingLayout(c, scale, elapsed.length) : null)
</script>

<!-- svelte-ignore a11y_click_events_have_key_events -->
<div
  class="chart-row"
  class:row-selected={selected}
  class:row-alt={odd}
  class:row-current={current}
  class:row-failed={failed}
  role="treeitem"
  aria-level={row.level}
  aria-selected={selected}
  aria-current={current ? 'true' : undefined}
  aria-label={label}
  tabindex={active ? 0 : -1}
  data-row-index={index}
  data-row-key={row.key}
  onclick={() => onpick(index)}
  onfocus={() => onfocusrow(index)}
>
  <div class="label-gutter">
    <WaterfallLabel {row} {current} {onJobClick} />
  </div>

  <div class="timeline">
    <svg width={scale.width} height={ROW_HEIGHT} aria-hidden="true" focusable="false">
      <line class="row-rule" x1="0" y1="0" x2={scale.plotEnd} y2="0" />
      {#if row.kind === 'fanout'}
        {#if connector !== undefined}
          <line class="connector-spine" x1={connector} y1={mid} x2={scale.plotEnd} y2={mid} />
        {/if}
      {:else if c && job}
        {#if connector !== undefined}
          <line class="connector-spine" x1={connector} y1="0" x2={connector} y2={ROW_HEIGHT} />
        {/if}
        {#if c.pending}
          <!-- A job that has not started is a point. Its shape is its status's shape, as in the row. -->
          <g class={`marker marker-${shape} bar bar-${slug(job.status)} ${role}`} class:resolve-fill={resolving} transform={`translate(${mx} ${mid})`}>
            <title>{job.type}: {job.status}</title>
            {#if shape === 'triangle'}
              <path class="shape fill" d={`M 0 ${-MARKER_HALF} L ${MARKER_HALF} ${MARKER_HALF - 1} L ${-MARKER_HALF} ${MARKER_HALF - 1} Z`} />
              <path class="mark-bang" d={`M 0 -2 L 0 2`} />
            {:else if shape === 'square'}
              <rect class="shape" x={-MARKER_HALF + 1} y={-MARKER_HALF + 1} width={(MARKER_HALF - 1) * 2} height={(MARKER_HALF - 1) * 2} rx="1.5" />
              <path class="mark-line" d="M -3 0 L 3 0" />
            {:else if shape === 'bars'}
              <rect class="shape fill" x="-5" y="-6" width="3.5" height="12" rx="1" />
              <rect class="shape fill" x="1.5" y="-6" width="3.5" height="12" rx="1" />
            {:else if shape === 'ring'}
              <circle class="shape dotted" r="5.5" />
            {:else}
              <path class="shape" d={`M 0 ${-MARKER_HALF} L ${MARKER_HALF} 0 L 0 ${MARKER_HALF} L ${-MARKER_HALF} 0 Z`} />
            {/if}
          </g>
          {#if labelX !== null}
            <text class="no-start" x={labelX} y={mid + 4}>{NO_START_LABEL}</text>
          {/if}
        {:else}
          <g>
            <title>{job.type}: {dur !== null ? `${formatDuration(dur)} (${job.status})` : job.status}</title>
            <rect
              class={`bar bar-${slug(job.status)} ${role}`}
              class:bar-running={job.status === 'running'}
              class:resolve-fill={resolving}
              x={c.x}
              y={(ROW_HEIGHT - BAR_HEIGHT) / 2}
              width={c.width}
              height={BAR_HEIGHT}
              rx="4"
            />
            {#if c.ongoing && ongoing}
              {#if c.broken}
                <!-- The bar is cut here, so its length is not its time: a break, and the real elapsed time beside it. -->
                <path class="break-halo" d={`M ${ongoing.breakX - 3} ${mid + 14} L ${ongoing.breakX + 1} ${mid - 14} M ${ongoing.breakX + 2} ${mid + 14} L ${ongoing.breakX + 6} ${mid - 14}`} />
                <path class="break-marker" d={`M ${ongoing.breakX - 3} ${mid + 14} L ${ongoing.breakX + 1} ${mid - 14} M ${ongoing.breakX + 2} ${mid + 14} L ${ongoing.breakX + 6} ${mid - 14}`} />
                {#if ongoing.labelFits}
                  <text class="ongoing-label" x={ongoing.labelX} y={mid + 4}>{elapsed}</text>
                {/if}
              {/if}
              <path class={`ongoing-marker ${role}`} d={`M ${ongoing.chevronX} ${mid - 7} L ${ongoing.chevronX + 8} ${mid} L ${ongoing.chevronX} ${mid + 7}`} />
              {#if ongoing.hasTail}
                <line class={`ongoing-tail ${role}`} x1={ongoing.tailStart} y1={mid} x2={ongoing.tailEnd} y2={mid} />
              {/if}
            {/if}
          </g>
          {#if !c.broken && c.width > 56 && dur !== null}
            <text class="bar-label" x={c.x + 8} y={mid + 4}>{formatDuration(dur)}</text>
          {/if}
        {/if}
      {/if}
    </svg>
  </div>
</div>

<style>
  .chart-row {
    display: grid;
    grid-template-columns: var(--label-width) var(--timeline-width);
    min-width: calc(var(--label-width) + var(--timeline-width));
    min-height: 48px;
    cursor: pointer;
  }

  .chart-row:hover {
    background: var(--bg-sunken);
  }

  .row-alt:not(:hover):not(.row-selected) {
    background: color-mix(in srgb, var(--bg-raised) 92%, var(--bg-sunken));
  }

  /* A failed row is the loudest row on the chart: a red wash across it and a red bar on its edge. */
  .row-failed {
    background: color-mix(in srgb, var(--sig-danger) 11%, var(--bg-raised));
  }

  .row-failed .label-gutter {
    box-shadow: inset var(--sp-1) 0 0 var(--sig-danger);
  }

  /* Selected is a fill and a bar, not a hairline: it reads from across the room. */
  .row-selected,
  .row-selected.row-failed {
    background: color-mix(in srgb, var(--accent) 16%, var(--bg-raised));
  }

  .row-selected .label-gutter {
    box-shadow: inset var(--sp-1) 0 0 var(--accent);
  }

  .row-selected.row-failed .label-gutter {
    box-shadow: inset var(--sp-1) 0 0 var(--sig-danger), inset calc(var(--sp-1) * 2) 0 0 var(--accent);
  }

  /* The page's own job also says so in words (a "this job" tag in the label); the edge repeats it. */
  .row-current:not(.row-selected):not(.row-failed) .label-gutter {
    box-shadow: inset var(--sp-1) 0 0 var(--accent);
  }

  .chart-row:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: -2px;
  }

  .label-gutter {
    position: sticky;
    left: 0;
    z-index: 2;
    display: flex;
    align-items: center;
    width: var(--label-width);
    min-width: 0;
    min-height: 48px;
    padding: 0 var(--sp-3);
    overflow: hidden;
    border-right: var(--border);
    background: inherit;
  }

  .timeline {
    min-width: 0;
  }

  svg {
    display: block;
    overflow: visible;
  }

  .row-rule {
    stroke: var(--hairline);
    stroke-width: 1;
  }

  .connector-spine {
    stroke: color-mix(in srgb, var(--accent) 52%, var(--hairline));
    stroke-width: 2;
    stroke-dasharray: 4 4;
  }

  .bar {
    fill: currentColor;
    color: var(--sig-neutral);
    opacity: 0.9;
  }

  /* Point markers: outline by default (pending is "not yet"), filled for failure and pause. */
  .marker {
    opacity: 1;
  }

  .marker .shape {
    fill: transparent;
    stroke: currentColor;
    stroke-width: 2;
    stroke-linejoin: round;
  }

  .marker .shape.fill {
    fill: currentColor;
  }

  .marker .shape.dotted {
    stroke-dasharray: 2.5 2.5;
  }

  .marker-triangle .shape {
    fill: currentColor;
  }

  .mark-bang,
  .mark-line {
    fill: none;
    stroke: var(--bg-raised);
    stroke-width: 2;
    stroke-linecap: round;
  }

  .mark-line {
    stroke: currentColor;
  }

  .bar-running {
    animation: wf-scan var(--dur-sweep) var(--ease) infinite alternate;
  }

  /* The legend's mark: two slanted strokes. A halo of the page colour keeps them readable over the bar. */
  .break-halo {
    fill: none;
    stroke: var(--bg-raised);
    stroke-width: 5;
    stroke-linecap: round;
  }

  .break-marker {
    fill: none;
    stroke: var(--fg-primary);
    stroke-width: 1.75;
    stroke-linecap: round;
  }

  .no-start {
    fill: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
  }

  .ongoing-label {
    fill: var(--fg-primary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    font-weight: var(--fw-label);
    font-feature-settings: var(--num);
  }

  .ongoing-tail {
    stroke: currentColor;
    stroke-width: 2;
    stroke-dasharray: 5 6;
    opacity: 0.42;
  }

  .ongoing-marker {
    fill: none;
    stroke: currentColor;
    stroke-linecap: round;
    stroke-linejoin: round;
    stroke-width: 2;
    opacity: 0.95;
  }

  .resolve-fill {
    animation: nodeResolve var(--dur-quick) var(--ease) 1;
  }

  .bar-label {
    fill: var(--bg-base);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    font-weight: var(--fw-label);
    pointer-events: none;
  }

  .role-ok { color: var(--sig-ok); }
  .role-info { color: var(--sig-info); }
  .role-danger { color: var(--sig-danger); }
  .role-warn { color: var(--sig-warn); }
  .role-neutral { color: var(--sig-neutral); }
  .role-purple { color: var(--sig-purple); }
  .role-paused { color: var(--sig-paused); }

  @keyframes wf-scan {
    from { opacity: 0.75; }
    to { opacity: 1; }
  }

  @keyframes nodeResolve {
    from { opacity: 0.15; }
    to { opacity: 1; }
  }

  @media (prefers-reduced-motion: reduce) {
    .bar-running {
      animation: none;
      opacity: 1;
    }
  }
</style>
