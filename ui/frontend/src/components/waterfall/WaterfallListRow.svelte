<script lang="ts">
  import { statusToken } from '../../lib/status'
  import { barPercent, formatDuration, jobDurationMs, markerShape, NO_START_LABEL, type Row, type Scale } from '../../lib/waterfall/geometry'
  import BreakMark from '../../lib/components/BreakMark.svelte'
  import WaterfallLabel from './WaterfallLabel.svelte'
  import type { Job, FanOut } from '../../lib/gen/jobs/v1/jobs_pb'

  // The phone layout of a row: a stacked entry with a duration bar, no horizontal scroll.
  let {
    row,
    index,
    scale,
    now,
    label,
    selected,
    active,
    current,
    onJobClick,
    onpick,
    onfocusrow,
  }: {
    row: Row<Job, FanOut>
    index: number
    scale: Scale
    now: number
    label: string
    selected: boolean
    active: boolean
    current: boolean
    onJobClick?: (jobId: string) => void
    onpick: (index: number) => void
    onfocusrow: (index: number) => void
  } = $props()

  const slug = (status: string) => (status || 'unknown').trim().toLowerCase().replace(/\s+/g, '-')

  let job = $derived(row.kind === 'fanout' ? null : row.job)
  let bar = $derived(job ? barPercent(job, scale, now) : null)
  let dur = $derived(job ? jobDurationMs(job, now) : null)
  let role = $derived(job ? `role-${statusToken(job.status).role}` : '')
</script>

<!-- svelte-ignore a11y_click_events_have_key_events -->
<div
  class="list-row"
  class:row-selected={selected}
  class:row-current={current}
  class:row-failed={job?.status === 'failed'}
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
  <WaterfallLabel {row} compact {current} {onJobClick} />
  {#if bar && job}
    <div class="track-line" style:padding-left={`calc(var(--sp-4) * ${row.level - 1})`}>
      <div class="track" aria-hidden="true">
        {#if bar.pending}
          <span class={`mark pending shape-${markerShape(job.status)} ${role}`} style:left="8px"></span>
        {:else}
          <span
            class={`fill bar bar-${slug(job.status)} ${role}`}
            class:ongoing={bar.ongoing}
            class:failed={job.status === 'failed'}
            style:left={`${bar.left}%`}
            style:width={`${bar.width}%`}
          ></span>
          {#if bar.broken}
            <span class="break" style:left={`${bar.left + bar.width}%`}><BreakMark size={14} /></span>
          {/if}
        {/if}
      </div>
      <span class="dur">{dur !== null ? formatDuration(dur) : NO_START_LABEL}{bar.broken ? ' elapsed' : bar.ongoing ? ' …' : ''}</span>
    </div>
  {/if}
</div>

<style>
  .list-row {
    display: grid;
    gap: var(--sp-1);
    min-width: 0;
    padding: var(--sp-2) var(--sp-3);
    border-top: var(--border);
    cursor: pointer;
  }

  .list-row:hover {
    background: var(--bg-sunken);
  }

  .row-failed {
    background: color-mix(in srgb, var(--sig-danger) 11%, var(--bg-raised));
    box-shadow: inset var(--sp-1) 0 0 var(--sig-danger);
  }

  .row-selected,
  .row-selected.row-failed {
    background: color-mix(in srgb, var(--accent) 16%, var(--bg-raised));
    box-shadow: inset var(--sp-1) 0 0 var(--accent);
  }

  .row-current:not(.row-selected):not(.row-failed) {
    box-shadow: inset var(--sp-1) 0 0 var(--accent);
  }

  .list-row:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: -2px;
    background: var(--bg-sunken);
  }

  .track-line {
    display: grid;
    grid-template-columns: minmax(0, 1fr) auto;
    align-items: center;
    gap: var(--sp-3);
    min-height: var(--sp-6);
  }

  .track {
    position: relative;
    height: var(--sp-2);
    border-radius: var(--radius-chip);
    background: var(--bg-sunken);
    box-shadow: inset 0 0 0 1px var(--hairline);
  }

  .list-row:hover .track,
  .row-selected .track {
    background: var(--bg-base);
  }

  .fill {
    position: absolute;
    top: 0;
    bottom: 0;
    min-width: var(--sp-1);
    border-radius: var(--radius-chip);
    background: currentColor;
    color: var(--sig-neutral);
  }

  /* Open-ended: the bar fades out to the right and ends in a chevron, as the gantt's dashed tail does. */
  .fill.ongoing {
    background: linear-gradient(90deg, currentColor 55%, transparent);
    border-right: 2px dashed currentColor;
  }

  /* Failure carries a pattern as well as red, so it reads in greyscale. */
  .fill.failed {
    background: repeating-linear-gradient(135deg, currentColor 0 var(--sp-1), color-mix(in srgb, currentColor 45%, transparent) var(--sp-1) var(--sp-2));
  }

  /* Cut short: the break and the word "elapsed" say the bar is not to scale. */
  .break {
    position: absolute;
    top: 50%;
    transform: translate(-30%, -50%);
    color: var(--fg-primary);
    line-height: 0;
  }

  /* A point marker wears its status's shape, the same one the row's glyph has. */
  .mark {
    position: absolute;
    top: 50%;
    width: var(--sp-3);
    height: var(--sp-3);
    border: 2px solid currentColor;
    background: var(--bg-base);
    transform: translate(-50%, -50%) rotate(45deg);
  }

  .mark.shape-triangle {
    border: 0;
    background: currentColor;
    clip-path: polygon(50% 0, 100% 100%, 0 100%);
    transform: translate(-50%, -50%);
  }

  .mark.shape-square {
    transform: translate(-50%, -50%);
    border-radius: var(--radius-chip);
  }

  .mark.shape-ring {
    transform: translate(-50%, -50%);
    border-style: dotted;
    border-radius: var(--radius-round);
  }

  .mark.shape-bars {
    transform: translate(-50%, -50%);
    border-width: 0 3px;
    background: transparent;
  }

  .dur {
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    font-feature-settings: var(--num);
    white-space: nowrap;
  }

  .role-ok { color: var(--sig-ok); }
  .role-info { color: var(--sig-info); }
  .role-danger { color: var(--sig-danger); }
  .role-warn { color: var(--sig-warn); }
  .role-neutral { color: var(--sig-neutral); }
  .role-purple { color: var(--sig-purple); }
  .role-paused { color: var(--sig-paused); }
</style>
