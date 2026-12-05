<script lang="ts">
  import { onMount } from 'svelte'
  import AreaChart from '../lib/components/AreaChart.svelte'
  import LoadFailure from '../lib/components/LoadFailure.svelte'
  import PageHeader from '../lib/components/PageHeader.svelte'
  import SegmentedControl from '../lib/components/SegmentedControl.svelte'
  import Select from '../lib/components/Select.svelte'
  import { deltaFlash } from '../lib/actions/deltaFlash'
  import type { Period } from '../lib/dashboardHistory'
  import { formatThroughput } from '../lib/dashboardModel'
  import { DASHBOARD } from '../lib/loadError'
  import { loadFailedTitle, setDocumentTitle, titleForPath } from '../lib/pageTitle'
  import RecentFailures from './dashboard/RecentFailures.svelte'
  import StatusGroups from './dashboard/StatusGroups.svelte'
  import TopQueues from './dashboard/TopQueues.svelte'
  import Verdict from './dashboard/Verdict.svelte'
  import { createDashboardPage } from './dashboard/dashboardPage.svelte'

  const periods: Period[] = ['1h', '24h', '7d', '30d']

  // The route renders; dashboard/dashboardPage.svelte.ts fetches, lib/dashboardModel.ts decides.
  const page = createDashboardPage()

  let snapshot = $derived(page.snapshot)
  let queueSelectOptions = $derived([
    { value: '', label: 'All queues' },
    ...(snapshot?.queues ?? []).map((queue) => ({ value: queue.name, label: queue.name })),
  ])
  // Nothing to show and the stats call failed: one plain page, not a half-drawn dashboard.
  let failedFirstLoad = $derived(!snapshot && page.statsError !== null)

  $effect(() => {
    setDocumentTitle(failedFirstLoad ? loadFailedTitle('the dashboard') : titleForPath('/'))
  })

  // The top queues come from the stats, which arrive after the chart's first request: ask for their
  // sparklines again when the set changes, instead of drawing flat placeholders until the next poll.
  let lastTopKey = ''
  $effect(() => {
    const key = page.topKey
    if (key === lastTopKey) return
    lastTopKey = key
    if (key !== '') void page.refreshHistory()
  })

  onMount(() => page.start())
</script>

<div class="dashboard">
  <PageHeader title="Dashboard" />

  {#if failedFirstLoad}
    <LoadFailure raw={page.statsError ?? ''} noun={DASHBOARD} onReload={page.reloadAll} />
  {:else if !snapshot}
    <div class="skeleton-block" role="status" aria-label="Loading dashboard">
      <div class="sk-headline"></div>
      <div class="sk-ops">
        {#each Array.from({ length: 5 }) as _}<div class="sk-cell"></div>{/each}
      </div>
      <div class="sk-triage"></div>
    </div>
    <section class="chart-section">
      <div class="section-header">
        <h2>Throughput</h2>
      </div>
      <div class="chart-skeleton"></div>
    </section>
  {:else}
    <Verdict {page} onReload={page.reloadAll} />

    <!-- The oldest pending job is the verdict row's own cell, which opens that queue's pending list: no second panel repeating it. -->
    <RecentFailures {page} />

    <StatusGroups {snapshot} />

    <section class="chart-section">
      <div class="section-header chart-header">
        <div class="titles">
          <h2>Throughput {page.chartQueue ? `- ${page.chartQueue}` : '- all queues'}</h2>
          <p>Completed and failed over {page.period} · history up to now, not the current state</p>
        </div>
        <div class="chart-controls">
          <span class="throughput-rate" title={`Finished jobs per minute over the last ${page.period}`}>
            <strong use:deltaFlash={page.throughput}>{formatThroughput(page.throughput)}</strong> jobs/min
          </span>
          <Select
            class="queue-selector"
            label="Filter throughput by queue"
            options={queueSelectOptions}
            value={page.chartQueue}
            onchange={(event) => page.setChartQueue((event.currentTarget as HTMLSelectElement).value)}
          />
          <SegmentedControl label="Throughput period" options={periods} value={page.period} onChange={(value) => page.setPeriod(value as Period)} />
        </div>
      </div>
      {#if page.historyError}
        <p class="chart-error" role="alert">Throughput history could not be loaded. Showing the last chart that did.</p>
      {/if}
      <AreaChart completed={page.history.completed} failed={page.history.failed} labels={page.history.labels} times={page.history.times} period={page.period} />
    </section>

    <TopQueues {page} />
  {/if}
</div>

<style>
  .dashboard {
    display: grid;
    /* One explicit column: a wide child (a table, the timeline) scrolls inside itself instead of stretching the page. */
    grid-template-columns: minmax(0, 1fr);
    gap: var(--sp-6);
    min-width: 0;
  }

  .dashboard h2 {
    color: var(--fg-primary);
    font-size: var(--fs-section);
    font-weight: var(--fw-head);
  }

  .chart-section {
    display: grid;
    gap: var(--sp-3);
    min-width: 0;
  }

  .section-header {
    display: flex;
    align-items: end;
    justify-content: space-between;
    gap: var(--sp-4);
  }

  .titles {
    display: grid;
    gap: var(--sp-1);
  }

  .titles p {
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  .chart-controls {
    display: flex;
    align-items: center;
    gap: var(--sp-3);
  }

  .throughput-rate {
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    font-feature-settings: var(--num);
    white-space: nowrap;
  }

  .throughput-rate strong {
    color: var(--fg-primary);
    font-size: var(--fs-emph);
  }

  .throughput-rate strong:global(.flash) {
    background: var(--sig-info-bg);
    color: var(--accent);
  }

  /* Match the segmented control beside it: 32px segments + 4px padding + 1px border, per side. */
  .chart-controls :global(.queue-selector) {
    min-height: calc(var(--ctl-md) + var(--sp-2) + 2px);
  }

  .chart-error {
    margin: 0;
    padding: var(--sp-2) var(--sp-3);
    border: 1px solid var(--sig-warn);
    border-radius: var(--radius-input);
    background: var(--sig-warn-bg);
    color: var(--sig-warn);
    font-size: var(--fs-label);
  }

  /* Loading: the same boxes the loaded page has, so nothing moves when the data lands. */
  .skeleton-block {
    display: grid;
    gap: var(--sp-3);
  }

  .sk-headline,
  .sk-cell,
  .sk-triage,
  .chart-skeleton {
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--skeleton);
  }

  .sk-headline {
    height: var(--ctl-md);
    width: 160px;
  }

  .sk-ops {
    display: grid;
    grid-template-columns: repeat(5, minmax(0, 1fr));
    gap: var(--sp-3);
  }

  .sk-cell {
    min-height: 72px;
  }

  .sk-triage {
    min-height: 220px;
  }

  .chart-skeleton {
    min-height: 260px;
  }


  @media (max-width: 1180px) {
    .sk-ops {
      grid-template-columns: repeat(3, minmax(0, 1fr));
    }
  }

  @media (max-width: 760px) {
    .dashboard {
      gap: var(--sp-4);
    }

    .section-header,
    .chart-controls {
      align-items: stretch;
      flex-direction: column;
    }

    .chart-controls :global(.queue-selector),
    .chart-controls :global(.field) {
      min-height: var(--ctl-touch);
    }

    .chart-controls :global(.segmented-control) {
      display: grid;
      grid-template-columns: repeat(4, minmax(0, 1fr));
    }

    .chart-controls :global(.segmented-control button) {
      min-height: var(--ctl-touch);
    }
  }

  @media (max-width: 639px) {
    .sk-ops {
      grid-template-columns: repeat(2, minmax(0, 1fr));
      gap: var(--sp-2);
    }

    .sk-cell {
      min-height: 64px;
    }
  }
</style>
