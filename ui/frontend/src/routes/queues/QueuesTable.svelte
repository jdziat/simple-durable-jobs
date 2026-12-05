<script lang="ts">
  import { deltaFlash } from '../../lib/actions/deltaFlash'
  import { ageRuleFor } from '../../lib/ageHeat'
  import AgeHeat from '../../lib/components/AgeHeat.svelte'
  import StatusBadge from '../../lib/components/StatusBadge.svelte'
  import StatusMix from '../../lib/components/StatusMix.svelte'
  import {
    ariaSortFor,
    mixLabel,
    OPEN_WORK_NOTE,
    PAUSED_JOBS_NOTE,
    openWorkParts,
    pausedBacklogGrowing,
    queueBacklog,
    rateFraction,
    mixSegments,
    queueJobsHref,
    queueRateLevel,
    rateText,
    type QueueRow,
    type QueueSortKey,
  } from '../../lib/queuesModel'
  import { failureRateTitle } from '../../lib/statusStrip'
  import { shouldOpenRow } from '../jobs/rowClick'
  import MixKey from './MixKey.svelte'
  import QueueActions from './QueueActions.svelte'
  import type { QueuesPage } from './queuesPage.svelte'

  let { page, narrow }: { page: QueuesPage; narrow: boolean } = $props()

  type Col = { label: string; sort?: QueueSortKey; align?: 'right'; title?: string }
  const columns: Col[] = [
    { label: 'Queue', sort: 'name' },
    { label: 'Open work', sort: 'backlog', align: 'right', title: OPEN_WORK_NOTE },
    { label: 'Pending', sort: 'pending', align: 'right' },
    { label: 'Running', sort: 'running', align: 'right' },
    { label: 'Paused jobs', sort: 'paused', align: 'right', title: PAUSED_JOBS_NOTE },
    { label: 'Failed', sort: 'failed', align: 'right' },
    { label: 'Fail rate · lifetime', sort: 'rate', align: 'right', title: 'Lifetime failed / (completed + failed + cancelled) for this queue. Under 1% is neutral, 1% to under 5% amber, 5% and over red.' },
    { label: 'Oldest pending', sort: 'oldest', align: 'right', title: 'Age of the oldest claimable pending job in this queue (paused queues included here). The status bar and the Dashboard leave paused queues out of their one figure.' },
    { label: 'Mix' },
    { label: 'Total', sort: 'total', align: 'right' },
    { label: 'Actions', align: 'right' },
  ]

  const open = (event: MouseEvent, queue: QueueRow) => {
    if (shouldOpenRow(event)) window.location.hash = queueJobsHref(queue.name)
  }

  function caret(sort: QueueSortKey): string {
    return page.view.sort === sort ? (page.view.dir === 'asc' ? '↑' : '↓') : ''
  }
</script>

{#snippet count(value: number, key: string, href: string, danger = false)}
  {#if value > 0}
    <a class="num count" class:danger data-col={key} href={href} use:deltaFlash={value}>{value.toLocaleString('en-US')}</a>
  {:else}
    <span class="num count zero" data-col={key} use:deltaFlash={value}>0</span>
  {/if}
{/snippet}

{#snippet age(queue: QueueRow)}
  {#if queue.oldestPendingAt !== null}
    <span title={ageRuleFor('pending').note}><AgeHeat ts={queue.oldestPendingAt} /></span>
  {:else}
    <span class="none" aria-label="Nothing pending">—</span>
  {/if}
{/snippet}

{#snippet state(queue: QueueRow)}
  {#if queue.isPaused}
    <StatusBadge status="paused" label="Queue paused" class="badge-paused" />
    {#if pausedBacklogGrowing(queue)}<span class="growing" title="Nothing claims these jobs while the queue is paused">backlog growing</span>{/if}
  {:else}
    <span class="state-active">active</span>
  {/if}
{/snippet}

{#if narrow}
  {#if page.loading && !page.hasData}
    <ul class="cards" aria-busy="true" aria-label="Loading queues">
      {#each Array.from({ length: 3 }) as _}<li class="card skeleton-card"></li>{/each}
    </ul>
  {:else}
    <ul class="cards" aria-label="Queues">
      {#each page.shown as queue (queue.name)}
        <li class="card" class:failing={queue.failed > 0} data-queue={queue.name}>
          <div class="card-top">
            <a class="queue-link mono" href={queueJobsHref(queue.name)}>{queue.name}</a>
            {@render state(queue)}
          </div>
          <dl>
            <div><dt title={OPEN_WORK_NOTE}>Open work</dt><dd><span class="num count" data-col="backlog" title={openWorkParts(queue)}>{queueBacklog(queue).toLocaleString('en-US')}</span></dd></div>
            <div><dt>Pending</dt><dd>{@render count(queue.pending, 'pending', queueJobsHref(queue.name, 'pending'))}</dd></div>
            <div><dt>Running</dt><dd>{@render count(queue.running, 'running', queueJobsHref(queue.name, 'running'))}</dd></div>
            <div><dt title={PAUSED_JOBS_NOTE}>Paused jobs</dt><dd>{@render count(queue.paused, 'paused', queueJobsHref(queue.name, 'paused'))}</dd></div>
            <div><dt>Failed</dt><dd>{@render count(queue.failed, 'failed', queueJobsHref(queue.name, 'failed'), true)}</dd></div>
            <div><dt>Fail rate · lifetime</dt><dd class="mono rate" data-level={queueRateLevel(queue)} title={failureRateTitle(queue.failed, queue.failed + queue.completed + queue.cancelled)}><span class="pct">{rateText(queue)}</span>{#if rateFraction(queue)} <span class="fraction">{rateFraction(queue)}</span>{/if}</dd></div>
            <div class="wide"><dt>Oldest pending</dt><dd>{@render age(queue)}</dd></div>
          </dl>
          <StatusMix segments={mixSegments(queue)} label={mixLabel(queue)} />
          <QueueActions {page} {queue} />
        </li>
      {/each}
    </ul>
  {/if}
{:else}
  <div class="table-scroll">
    <table class="queues-table" aria-label="Queues">
      <thead>
        <tr>
          {#each columns as column}
            <th scope="col" class:right={column.align === 'right'} title={column.title} aria-sort={column.sort ? ariaSortFor(column.sort, page.view) : undefined}>
              {#if column.sort}
                {@const key = column.sort}
                <button type="button" class="sort" class:right={column.align === 'right'} onclick={() => page.sortBy(key)}>
                  <span>{column.label}</span>
                  <span class="sort-caret" aria-hidden="true">{caret(key)}</span>
                </button>
              {:else}
                {column.label}{#if column.label === 'Mix'}<MixKey inline />{/if}
              {/if}
            </th>
          {/each}
        </tr>
      </thead>
      <tbody>
        {#if page.loading && !page.hasData}
          {#each Array.from({ length: 4 }) as _}
            <tr class="skeleton-row">
              {#each columns as column, c}
                <td><span class="skeleton" style={`width:${c === 0 ? '60%' : '40%'}`}></span></td>
              {/each}
            </tr>
          {/each}
        {:else}
          {#each page.shown as queue (queue.name)}
            <tr class="clickable" class:failing={queue.failed > 0} onclick={(event) => open(event, queue)}>
              <td class="name-cell">
                <span class="queue-name">
                  <a class="queue-link mono" href={queueJobsHref(queue.name)}>{queue.name}</a>
                  {@render state(queue)}
                </span>
              </td>
              <td class="right"><span class="num count" class:zero={queueBacklog(queue) === 0} data-col="backlog" title={openWorkParts(queue)}>{queueBacklog(queue).toLocaleString('en-US')}</span></td>
              <td class="right">{@render count(queue.pending, 'pending', queueJobsHref(queue.name, 'pending'))}</td>
              <td class="right">{@render count(queue.running, 'running', queueJobsHref(queue.name, 'running'))}</td>
              <td class="right">{@render count(queue.paused, 'paused', queueJobsHref(queue.name, 'paused'))}</td>
              <td class="right">{@render count(queue.failed, 'failed', queueJobsHref(queue.name, 'failed'), true)}</td>
              <td class="right mono rate" class:zero={queue.failed === 0} data-level={queueRateLevel(queue)} title={failureRateTitle(queue.failed, queue.failed + queue.completed + queue.cancelled)}>{rateText(queue)}{#if rateFraction(queue)}<span class="fraction">{rateFraction(queue)}</span>{/if}</td>
              <td class="right">{@render age(queue)}</td>
              <td class="mix-cell"><StatusMix segments={mixSegments(queue)} label={mixLabel(queue)} /></td>
              <td class="right"><span class="num count total" data-col="total">{queue.total.toLocaleString('en-US')}</span></td>
              <td class="right"><QueueActions {page} {queue} /></td>
            </tr>
          {/each}
        {/if}
      </tbody>
    </table>
  </div>
{/if}

<style>
  .table-scroll {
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
    font-size: var(--fs-body);
  }

  th {
    height: 36px;
    padding: 0 var(--sp-2);
    border-bottom: var(--border);
    color: var(--fg-secondary);
    font-size: var(--fs-micro);
    font-weight: var(--fw-label);
    letter-spacing: var(--tracking-caps);
    text-align: left;
    text-transform: uppercase;
    white-space: nowrap;
  }

  /* Ten columns: a tighter cell so a paused row (its state words wrap under the name) still fits at 1280. */
  td {
    height: 48px;
    padding: 0 var(--sp-2);
    border-bottom: var(--border);
    vertical-align: middle;
  }

  tbody tr:last-child td {
    border-bottom: 0;
  }

  .right {
    text-align: right;
  }

  /* >= 24px hit area on the header sort buttons (WCAG 2.5.8); 28px to match the other row controls. */
  .sort {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-1);
    min-height: var(--ctl-sm);
    margin: 0 calc(var(--sp-1) * -1);
    padding: 0 var(--sp-1);
    border: 0;
    border-radius: var(--radius-input);
    background: transparent;
    color: inherit;
    font: inherit;
    letter-spacing: inherit;
    text-transform: inherit;
    cursor: pointer;
  }

  .sort:hover {
    color: var(--fg-primary);
  }

  .sort:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 1px;
  }

  /* Only the active column shows a glyph; the rest stay quiet. */
  .sort-caret {
    min-width: 1ch;
    font-family: var(--font-mono);
  }

  tr.clickable {
    cursor: pointer;
  }

  tr.clickable:hover {
    background: var(--bg-sunken);
  }

  /* A queue with failures wears a 3px edge: the row says so without recolouring its numbers. */
  tr.failing > td:first-child {
    box-shadow: inset 3px 0 0 var(--sig-danger);
  }

  /* The state words (a "Queue paused" badge and "backlog growing") wrap under the name instead of widening the
     column: a paused row used to make the table 23px wider than its box at 1280px, so it scrolled sideways. */
  .queue-name {
    display: inline-flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--sp-1) var(--sp-2);
  }

  .queue-link,
  a.count {
    display: inline-flex;
    align-items: center;
    min-height: 24px;
  }

  .queue-link {
    color: var(--fg-primary);
    font-weight: var(--fw-label);
    text-decoration: none;
  }

  .queue-link:hover {
    text-decoration: underline;
  }

  .queue-link:focus-visible,
  .count:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  .growing {
    color: var(--sig-warn);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
  }

  .state-active {
    color: var(--fg-muted);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
  }

  .mono,
  .num {
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
  }

  .num {
    display: inline-block;
    min-width: 3ch;
    text-align: right;
    font-variant-numeric: tabular-nums;
  }

  .count {
    color: var(--fg-primary);
    text-decoration: none;
  }

  a.count:hover {
    text-decoration: underline;
  }

  /* A zero steps back; only a real failure count carries danger. */
  .zero {
    color: var(--fg-secondary);
  }

  .count.danger {
    color: var(--sig-danger);
    font-weight: var(--fw-head);
  }

  .total {
    color: var(--fg-secondary);
  }

  .rate {
    white-space: nowrap;
  }

  /* The rate wears its severity (the thresholds are statusStrip's FAIL_RATE_*): neutral under 1%, amber, red. */
  .rate[data-level='warn'] {
    color: var(--sig-warn);
  }

  .rate[data-level='danger'] {
    color: var(--sig-danger);
  }

  /* The denominator, in words you do not have to hover for: smaller and quieter, under the percentage. */
  .fraction {
    display: block;
    color: var(--fg-secondary);
    font-size: var(--fs-micro);
  }

  dd .fraction {
    display: block;
    margin-left: var(--sp-1);
  }

  .none {
    color: var(--fg-secondary);
  }

  .mix-cell {
    width: 18%;
    min-width: 120px;
  }

  .num:global(.flash) {
    background: var(--accent-ring);
  }

  .skeleton-row td {
    height: 48px;
  }

  .skeleton {
    display: inline-block;
    height: 10px;
    border-radius: var(--radius-chip);
    background: var(--skeleton);
  }

  .cards {
    display: grid;
    gap: var(--sp-2);
    margin: 0;
    padding: 0;
    list-style: none;
  }

  .card {
    display: grid;
    gap: var(--sp-3);
    padding: var(--sp-3);
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
  }

  .card.failing {
    border-color: color-mix(in srgb, var(--sig-danger) 45%, var(--hairline));
  }

  .skeleton-card {
    min-height: 168px;
    background: var(--skeleton);
  }

  .card-top {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-3);
    min-height: var(--ctl-touch);
  }

  .card-top .queue-link {
    display: inline-flex;
    align-items: center;
    min-height: var(--ctl-touch);
    overflow-wrap: anywhere;
  }

  dl {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: var(--sp-2) var(--sp-3);
    margin: 0;
  }

  dl > div {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-2);
    min-height: var(--sp-6);
  }

  dl > .wide {
    grid-column: 1 / -1;
  }

  dt {
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  dd {
    margin: 0;
  }

  .card a.count {
    display: inline-flex;
    align-items: center;
    justify-content: flex-end;
    min-width: var(--ctl-touch);
    min-height: var(--ctl-touch);
    margin: calc((var(--ctl-touch) - var(--sp-6)) / -2) 0;
  }

</style>
