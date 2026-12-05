<script lang="ts">
  import { onDestroy, onMount, tick, untrack } from 'svelte'
  import BreakMark from '../lib/components/BreakMark.svelte'
  import StatusGlyph from '../lib/components/StatusGlyph.svelte'
  import { createClock } from '../lib/stores/clock.svelte'
  import { clampIndex, treeAction } from '../lib/waterfall/keys'
  import {
    AXIS_HEIGHT, buildRows, computeDomain, connectorStarts, filterRows, formatDuration, jobDurationMs,
    layoutFor, makeScale, SCALE_NOTE, SCALE_NOTE_COMPACT, summarize, summaryText, ticks as makeTicks, tickLabel, type Row,
  } from '../lib/waterfall/geometry'
  import WaterfallAxis from './waterfall/WaterfallAxis.svelte'
  import WaterfallDetail from './waterfall/WaterfallDetail.svelte'
  import WaterfallLegend from './waterfall/WaterfallLegend.svelte'
  import WaterfallListRow from './waterfall/WaterfallListRow.svelte'
  import WaterfallRow from './waterfall/WaterfallRow.svelte'
  import type { Job, FanOut } from '../lib/gen/jobs/v1/jobs_pb'

  let {
    root,
    fanOuts,
    children,
    onJobClick,
    truncated = false,
    focusId = '',
    failedOnly = $bindable(false),
    jumpTo = null,
  }: {
    root: Job
    fanOuts: FanOut[]
    children: Job[]
    onJobClick?: (jobId: string) => void
    /** The server cut the tree short (GetWorkflowResponse.truncated): say so. */
    truncated?: boolean
    /** The job the page is about: marked and focusable first. */
    focusId?: string
    /** Show only failed jobs (and the groups they sit in). The page can set it from a "show failed" link. */
    failedOnly?: boolean
    /** Select and focus this job's row (a link elsewhere on the page asked for it); `n` makes a repeat request count. */
    jumpTo?: { id: string; n: number } | null
  } = $props()

  let width = $state(0)
  let selectedKey = $state<string | null>(null)
  let activeKey = $state<string | null>(null)
  let resolvingIds = $state<Set<string>>(new Set())
  let treeEl = $state<HTMLDivElement | null>(null)
  let panelEl = $state<HTMLElement | null>(null)
  let titleId = $props.id()

  let previousStatuses = new Map<string, string>()
  let resolveTimer: ReturnType<typeof setTimeout> | null = null

  // One clock for the whole chart: every bar and every label reads the same "now". It ticks while
  // any job is still running (so an open-ended bar keeps growing) and is read again when data changes.
  const clock = createClock(1000)
  const now = $derived(clock.now)
  const anyOpen = $derived([root, ...children].some((j) => !!j.startedAt && !j.completedAt))
  $effect(() => {
    void root
    void children
    untrack(() => clock.tick())
  })
  $effect(() => {
    if (anyOpen) clock.start()
    else clock.stop()
  })
  onMount(() => () => clock.stop())

  $effect(() => {
    const resolved = new Set<string>()
    for (const job of [root, ...children]) {
      const previous = previousStatuses.get(job.id)
      if (previous && previous !== 'completed' && job.status === 'completed') resolved.add(job.id)
      previousStatuses.set(job.id, job.status)
    }
    if (resolved.size > 0) {
      resolvingIds = resolved
      if (resolveTimer) clearTimeout(resolveTimer)
      resolveTimer = setTimeout(() => {
        resolvingIds = new Set()
        resolveTimer = null
      }, 220)
    }
  })

  onDestroy(() => {
    if (resolveTimer) clearTimeout(resolveTimer)
  })

  const layout = $derived(layoutFor(width))
  const allRows = $derived(buildRows(root, fanOuts, children))
  const rows = $derived(failedOnly ? filterRows(allRows, (j) => j.status === 'failed') : allRows)
  const domain = $derived(computeDomain(root, children, now))
  // The stacked list draws its bars on a virtual track as wide as the screen allows.
  const scale = $derived(makeScale(domain, layout.compact ? Math.max(200, width - 48) : layout.timelineWidth))
  const tickList = $derived(makeTicks(scale))
  const connectors = $derived(connectorStarts(rows, scale, now))
  const summary = $derived(summarize(root, children, fanOuts.length, now))
  const failedCount = $derived(summary.count('failed'))

  const activeIndex = $derived.by(() => {
    const at = rows.findIndex((r) => r.key === activeKey)
    if (at >= 0) return at
    const home = rows.findIndex((r) => r.kind !== 'fanout' && r.job.id === focusId)
    return clampIndex(home, rows.length)
  })
  // The selection is the JOB, not the visible row: a poll or the failed-only filter can hide its row
  // while the job is still there, and the panel stays. Only a job that left the workflow is "gone".
  const selected = $derived(allRows.find((r) => r.key === selectedKey) ?? null)
  const selectedGone = $derived(selectedKey !== null && selected === null)

  function rowLabel(row: Row<Job, FanOut>): string {
    if (row.kind === 'fanout') {
      const fo = row.fanOut
      return `Fan-out ${fo.strategy || ''}, ${row.status}, ${fo.completedCount} of ${fo.totalCount} completed${fo.failedCount > 0 ? `, ${fo.failedCount} failed` : ''}`.replace(/\s+,/, ',')
    }
    const dur = jobDurationMs(row.job, now)
    const what = row.kind === 'root' ? 'Workflow root' : 'Job'
    return `${what} ${row.job.type}, ${row.job.status}${dur !== null ? `, ${formatDuration(dur)}` : ', not started'}`
  }

  function pick(index: number) {
    const row = rows[index]
    if (!row) return
    activeKey = row.key
    selectedKey = selectedKey === row.key ? null : row.key
    if (selectedKey) void revealPanel()
  }

  function onfocusrow(index: number) {
    const row = rows[index]
    if (row) activeKey = row.key
  }

  async function focusRow(index: number) {
    const row = rows[index]
    if (!row) return
    activeKey = row.key
    await tick()
    const el = treeEl?.querySelector<HTMLElement>(`[data-row-index="${index}"]`)
    el?.focus()
    el?.scrollIntoView({ block: 'nearest' })
  }

  // On a phone the panel opens under a long list: bring it into view without moving focus.
  async function revealPanel() {
    await tick()
    if (layout.compact) panelEl?.scrollIntoView({ block: 'nearest' })
  }

  function openRow(row: Row<Job, FanOut>) {
    if (row.kind === 'fanout') {
      selectedKey = selectedKey === row.key ? null : row.key
      return
    }
    if (onJobClick) onJobClick(row.job.id)
    else window.location.hash = `#/jobs/${encodeURIComponent(row.job.id)}`
  }

  function onkeydown(event: KeyboardEvent) {
    if (event.metaKey || event.ctrlKey || event.altKey) return
    const target = event.target as HTMLElement | null
    const rowEl = target?.closest<HTMLElement>('[role="treeitem"]')
    if (!rowEl) return
    const index = Number(rowEl.dataset.rowIndex)
    const action = treeAction(event.key, index, rows.length)
    if (!action) return
    // Enter and Space belong to the row itself; on an inner link or button they keep their own meaning.
    if ((action.type === 'open' || action.type === 'toggle') && target !== rowEl) return
    if (action.type === 'close' && selectedKey === null) return
    event.preventDefault()
    if (action.type === 'move') void focusRow(action.index)
    else if (action.type === 'open') openRow(rows[index])
    else if (action.type === 'toggle') pick(index)
    else if (action.type === 'close') closePanel(true)
  }

  function closePanel(refocus = false) {
    const key = selectedKey
    selectedKey = null
    if (refocus && key) {
      const at = rows.findIndex((r) => r.key === key)
      if (at >= 0) void focusRow(at)
    }
  }

  // A link elsewhere on the page ("failed job X") asks for its row: select it, focus it.
  let lastJump = 0
  $effect(() => {
    const j = jumpTo
    if (!j || j.n === lastJump) return
    lastJump = j.n
    untrack(() => {
      const key = `job:${j.id}`
      const row = allRows.find((r) => r.key === key)
      if (!row) return
      selectedKey = key
      const at = rows.findIndex((r) => r.key === key)
      if (at >= 0) void focusRow(at)
      void revealPanel()
    })
  })

  const selection = $derived(selected ? (selected.kind === 'fanout' ? { kind: 'fanout' as const, fanOut: selected.fanOut, status: selected.status } : { kind: 'job' as const, job: selected.job }) : null)
  const axisLabel = $derived(`Time axis, ${tickLabel(domain.start, 1000)} to ${tickLabel(domain.end, 1000)}${domain.focused ? '. Scale: finished jobs only; running jobs are cut short with a break' : ''}`)
</script>

<div class="waterfall-chart" bind:clientWidth={width}>
  <div class="chart-header">
    <div class="header-left">
      <h2 id={titleId}>Workflow timeline</h2>
      <div class="summary-stats" aria-hidden="true">
        <span class="stat"><span class="stat-count">{summary.jobs}</span> jobs</span>
        <span class="stat-sep">|</span>
        <span class="stat stat-completed"><StatusGlyph status="completed" /><span class="stat-count">{summary.count('completed')}</span> completed</span>
        <span class="stat stat-running"><StatusGlyph status="running" /><span class="stat-count">{summary.count('running')}</span> running</span>
        {#if failedCount > 0}
          <span class="stat stat-failed"><StatusGlyph status="failed" /><span class="stat-count">{failedCount}</span> failed</span>
        {/if}
        {#if summary.totalMs !== null}
          <span class="stat-sep">|</span>
          <span class="stat stat-total-inline">{formatDuration(summary.totalMs)}</span>
        {/if}
      </div>
      <!-- On a phone the total sits on the title's row (the counts fill the line under it). -->
      {#if summary.totalMs !== null}
        <span class="stat stat-total-title" aria-hidden="true">{formatDuration(summary.totalMs)}</span>
      {/if}
      <!-- The chart as a sentence, for assistive tech. -->
      <p id={`${titleId}-summary`} class="visually-hidden">{summaryText(summary)}</p>
    </div>
    <div class="header-right">
      {#if failedCount > 0}
        <button type="button" class="ctl failed-filter" aria-pressed={failedOnly} onclick={() => { failedOnly = !failedOnly }}>
          {failedOnly ? 'Showing failed only' : `Show failed only (${failedCount})`}
        </button>
      {/if}
      {#if layout.compact}
        <details class="key">
          <summary>Key</summary>
          <WaterfallLegend />
        </details>
      {:else}
        <WaterfallLegend />
      {/if}
    </div>
  </div>

  {#if truncated}
    <p class="truncated" role="note">The server returned only part of this workflow, so the timeline is incomplete.</p>
  {/if}

  <!-- Plain words, shown whenever the axis is not the whole story. At every width. -->
  {#if domain.focused}
    {#if layout.compact}
      <!-- One line on a phone (the Key explains the mark); the whole sentence stays in the tooltip and for assistive tech. -->
      <p class="scale-note compact-note" role="note" title={SCALE_NOTE}><BreakMark size={14} /> <span aria-hidden="true">{SCALE_NOTE_COMPACT}</span><span class="visually-hidden">{SCALE_NOTE}</span></p>
    {:else}
      <p class="scale-note" role="note"><BreakMark size={14} /> {SCALE_NOTE}</p>
    {/if}
  {/if}

  {#if width > 0}
    <div
      class="gantt-scroll"
      class:compact={layout.compact}
      role="region"
      aria-label="Workflow timeline"
      style={`--label-width:${layout.labelWidth}px;--timeline-width:${layout.timelineWidth}px;`}
    >
      {#if !layout.compact}
        <div class="axis-row">
          <div class="label-gutter axis-label">Job</div>
          <div class="timeline" style={`height:${AXIS_HEIGHT}px`}>
            <WaterfallAxis {scale} ticks={tickList} label={axisLabel} />
          </div>
        </div>
      {/if}

      <!-- Arrow keys, Home/End, Enter (open the job), Space (details), Escape (close): see waterfall/keys.ts. -->
      <div
        class="tree"
        role="tree"
        aria-label={`Workflow jobs, ${summaryText(summary)}`}
        aria-describedby={`${titleId}-summary`}
        tabindex="-1"
        bind:this={treeEl}
        {onkeydown}
      >
        {#each rows as row, index (row.key)}
          {#if layout.compact}
            <WaterfallListRow
              {row}
              {index}
              {scale}
              {now}
              label={rowLabel(row)}
              selected={selectedKey === row.key}
              active={index === activeIndex}
              current={row.kind !== 'fanout' && row.job.id === focusId}
              {onJobClick}
              onpick={pick}
              {onfocusrow}
            />
          {:else}
            <WaterfallRow
              {row}
              {index}
              {scale}
              {now}
              label={rowLabel(row)}
              connector={row.kind === 'fanout' ? connectors.get(row.fanOut.id) : row.job.fanOutId ? connectors.get(row.job.fanOutId) : undefined}
              selected={selectedKey === row.key}
              active={index === activeIndex}
              current={row.kind !== 'fanout' && row.job.id === focusId}
              resolving={row.kind !== 'fanout' && resolvingIds.has(row.job.id)}
              odd={index % 2 === 1}
              {onJobClick}
              onpick={pick}
              {onfocusrow}
            />
          {/if}
        {/each}
      </div>
    </div>
  {/if}

  {#if selectedGone}
    <aside class="gone" role="status">
      <span>That {selectedKey?.startsWith('fanout:') ? 'fan-out' : 'job'} is no longer in this workflow.</span>
      <button type="button" class="gone-close" onclick={() => closePanel()}>Close</button>
    </aside>
  {/if}

  {#if selection}
    <div bind:this={panelEl}>
      <WaterfallDetail
        {selection}
        {now}
        onClose={() => closePanel(true)}
        onOpen={onJobClick}
      />
    </div>
  {/if}
</div>

<style>
  .waterfall-chart {
    position: relative;
    overflow: hidden;
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    color: var(--fg-primary);
    box-shadow: inset 0 1px 0 var(--inset-sheen);
  }

  .chart-header {
    position: relative;
    display: flex;
    flex-wrap: wrap;
    align-items: flex-start;
    justify-content: space-between;
    gap: var(--sp-4);
    padding: var(--sp-4);
    border-bottom: var(--border);
  }

  .header-left,
  .header-right {
    display: grid;
    gap: var(--sp-2);
    min-width: 0;
  }

  .header-right {
    justify-items: end;
  }

  h2 {
    margin: 0;
    font-size: var(--fs-section);
    font-weight: var(--fw-head);
  }

  .summary-stats {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--sp-2);
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    font-feature-settings: var(--num);
  }

  .stat {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-1);
  }

  .stat-count {
    color: var(--fg-primary);
    font-weight: var(--fw-head);
  }

  /* A drawn hairline, not a glyph: a "|" is decoration, and as text it would have to meet text contrast. */
  .stat-sep {
    width: 1px;
    height: 12px;
    overflow: hidden;
    background: var(--hairline-strong);
    font-size: 0;
  }

  .stat-total-title {
    display: none;
  }

  .stat-failed {
    color: var(--sig-danger);
    font-weight: var(--fw-head);
  }

  .truncated {
    margin: 0;
    padding: var(--sp-2) var(--sp-4);
    border-bottom: var(--border);
    background: color-mix(in srgb, var(--sig-warn) 12%, var(--bg-raised));
    color: var(--fg-primary);
    font-size: var(--fs-label);
  }

  .scale-note {
    display: flex;
    align-items: flex-start;
    gap: var(--sp-2);
    margin: 0;
    padding: var(--sp-2) var(--sp-4);
    border-bottom: var(--border);
    background: color-mix(in srgb, var(--sig-warn) 9%, var(--bg-raised));
    color: var(--fg-primary);
    font-size: var(--fs-label);
  }

  .gone {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-3);
    padding: var(--sp-2) var(--sp-4);
    border-top: 2px solid var(--sig-warn);
    background: var(--bg-sunken);
    color: var(--fg-primary);
    font-size: var(--fs-label);
  }

  .gone-close {
    min-height: var(--ctl-touch);
    padding: 0 var(--sp-4);
    border: var(--border-strong);
    border-radius: var(--radius-input);
    background: var(--bg-raised);
    color: var(--fg-primary);
    font: inherit;
    cursor: pointer;
  }

  .gone-close:focus-visible,
  .key summary:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  .key summary {
    display: inline-flex;
    align-items: center;
    min-height: var(--ctl-touch);
    padding: 0 var(--sp-3);
    border: 1px solid var(--input-border);
    border-radius: var(--radius-input);
    color: var(--fg-primary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    cursor: pointer;
  }

  /* The Key opens over the chart (a popover), so opening it moves nothing and the closed chart stays short. */
  /* Anchored to the Key button's own wrapper: it opens directly under the button, right-aligned with it (a
     narrow card, so it stays inside the chart at 375 too), and never reaches back up over the title or the counts. */
  .key {
    position: relative;
  }

  .key[open] :global(.legend) {
    position: absolute;
    top: calc(100% + var(--sp-1));
    right: 0;
    z-index: 5;
    width: 13.5rem;
    padding: var(--sp-3);
    border: var(--border-strong);
    border-radius: var(--radius-input);
    background: var(--bg-raised);
    box-shadow: var(--shadow-2);
  }

  .gantt-scroll {
    --label-width: 420px;

    overflow-x: auto;
    -webkit-overflow-scrolling: touch;
  }

  /* The phone layout is a list: nothing scrolls sideways. */
  .gantt-scroll.compact {
    overflow-x: visible;
  }

  .axis-row {
    display: grid;
    grid-template-columns: var(--label-width) var(--timeline-width);
    min-width: calc(var(--label-width) + var(--timeline-width));
  }

  .label-gutter {
    position: sticky;
    left: 0;
    z-index: 2;
    display: flex;
    align-items: center;
    width: var(--label-width);
    min-height: 36px;
    padding: 0 var(--sp-3);
    border-right: var(--border);
    background: var(--bg-raised);
    color: var(--fg-secondary);
    font-size: var(--fs-micro);
    font-weight: var(--fw-label);
    letter-spacing: var(--tracking-caps);
    text-transform: uppercase;
  }

  .timeline {
    min-width: 0;
  }

  .tree:focus {
    outline: none;
  }

  .failed-filter {
    min-height: var(--ctl-sm);
  }

  @media (max-width: 767px) {
    .chart-header {
      gap: var(--sp-1) var(--sp-2);
      padding: var(--sp-2) var(--sp-3);
    }

    .header-left {
      display: grid;
      grid-template-columns: minmax(0, 1fr) auto;
      align-items: baseline;
      flex: 1 1 auto;
      gap: var(--sp-1) var(--sp-2);
    }

    .header-left h2 {
      grid-column: 1;
    }

    .stat-total-title {
      display: inline-flex;
      grid-column: 2;
      grid-row: 1;
      color: var(--fg-secondary);
      font-family: var(--font-mono);
      font-size: var(--fs-label);
      font-feature-settings: var(--num);
    }

    .stat-total-inline {
      display: none;
    }

    .summary-stats {
      grid-column: 1 / -1;
    }

    /* Failed toggle and Key side by side: one row of controls, beside the title when there is room. */
    .header-right {
      display: flex;
      flex: 0 0 auto;
      flex-wrap: nowrap;
      align-items: flex-start;
      gap: var(--sp-2);
    }

    /* A "|" between figures orphans at the end of a wrapped row; the gap already separates them. */
    .stat-sep {
      display: none;
    }

    .scale-note {
      padding: var(--sp-2) var(--sp-3);
    }

    .compact-note {
      align-items: center;
      padding-block: var(--sp-1);
      white-space: nowrap;
    }

    .failed-filter {
      min-height: var(--ctl-touch);
    }
  }
</style>
