<script lang="ts">
  import { deltaFlash } from '../../lib/actions/deltaFlash'
  import Sparkline from '../../lib/components/Sparkline.svelte'
  import { queueBacklog, topQueues } from '../../lib/dashboardModel'
  import { OPEN_WORK_NOTE, openWorkParts } from '../../lib/queuesModel'
  import { queueJobsHref } from '../../lib/queuesModel'
  import { shouldOpenRow } from '../jobs/rowClick'
  import type { DashboardPage } from './dashboardPage.svelte'

  let { page }: { page: DashboardPage } = $props()

  let queues = $derived(topQueues(page.snapshot?.queues ?? []))

  function open(event: MouseEvent, name: string) {
    if (shouldOpenRow(event)) window.location.hash = queueJobsHref(name)
  }
</script>

<section class="top-queues">
  <div class="section-header">
    <h2>Top queues</h2>
    <a class="view-all" href="#/queues">All queues</a>
  </div>

  <div class="table-wrap">
    <table class="queues-table" aria-label="Top queues by backlog">
      <thead>
        <tr>
          <th scope="col">Queue</th>
          <th scope="col" class="right" title={OPEN_WORK_NOTE}>Open work</th>
          <th scope="col" class="right">Failed</th>
          <th scope="col" class="spark-col">Throughput</th>
        </tr>
      </thead>
      <tbody>
        {#each queues as queue (queue.name)}
          <tr class="clickable" onclick={(event) => open(event, queue.name)}>
            <td class="queue-name"><a href={queueJobsHref(queue.name)}>{queue.name}</a></td>
            <td class="num" title={openWorkParts(queue)} use:deltaFlash={queueBacklog(queue)}>{queueBacklog(queue).toLocaleString('en-US')}</td>
            <td class="num failed-cell" class:has-failures={queue.failed > 0} use:deltaFlash={queue.failed}>{queue.failed.toLocaleString('en-US')}</td>
            <td class="spark-cell spark-col" use:deltaFlash={page.sparklines[queue.name]?.join(',') ?? ''}>
              <Sparkline data={page.sparklines[queue.name] ?? []} color="var(--fg-secondary)" label={`${queue.name} throughput`} />
            </td>
          </tr>
        {/each}
      </tbody>
    </table>
  </div>
</section>

<style>
  .top-queues {
    display: grid;
    gap: var(--sp-3);
    min-width: 0;
  }

  .section-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-4);
  }

  h2 {
    color: var(--fg-primary);
    font-size: var(--fs-section);
    font-weight: var(--fw-head);
  }

  .view-all {
    display: inline-flex;
    align-items: center;
    min-height: var(--ctl-md);
    color: var(--accent-text);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    text-decoration: none;
  }

  .view-all:hover {
    text-decoration: underline;
  }

  .view-all:focus-visible,
  .queue-name a:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  .table-wrap {
    position: relative; /* containing block for the visually-hidden labels inside */
    overflow-x: auto;
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    box-shadow: inset 0 1px 0 var(--inset-sheen);
  }

  .queues-table {
    width: 100%;
    border-collapse: collapse;
    color: var(--fg-primary);
  }

  th,
  td {
    height: var(--row-h);
    padding: 0 var(--sp-3);
    border-bottom: var(--border);
    font-size: var(--fs-body);
    text-align: left;
    vertical-align: middle;
  }

  th {
    height: 36px;
    color: var(--fg-secondary);
    font-size: var(--fs-micro);
    font-weight: var(--fw-label);
    letter-spacing: var(--tracking-caps);
    text-transform: uppercase;
  }

  tbody tr:last-child td {
    border-bottom: 0;
  }

  tr.clickable {
    cursor: pointer;
  }

  tr.clickable:hover {
    background: var(--bg-sunken);
  }

  .queue-name,
  .num {
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
  }

  .queue-name a {
    display: inline-flex;
    align-items: center;
    min-height: var(--ctl-sm);
    color: var(--fg-primary);
    text-decoration: none;
  }

  .right,
  .num {
    text-align: right;
  }

  /* A zero steps back; a count carries danger only when there is one. Same rule as the status census. */
  .failed-cell {
    color: var(--fg-secondary);
  }

  .failed-cell.has-failures {
    color: var(--sig-danger);
  }

  .spark-col {
    width: 132px;
    color: var(--fg-secondary);
  }

  .num:global(.flash),
  .spark-cell:global(.flash) {
    background: var(--sig-info-bg);
  }

  /* 375: the trend column is the one that does not fit; queue, backlog and failed do. */
  @media (max-width: 639px) {
    .spark-col {
      display: none;
    }

    td.queue-name a,
    .view-all {
      min-height: var(--ctl-touch);
    }

    th,
    td {
      height: var(--ctl-touch);
    }
  }
</style>
