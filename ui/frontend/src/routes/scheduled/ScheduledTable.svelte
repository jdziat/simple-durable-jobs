<script lang="ts">
  import HealthGlyph from '../../lib/components/HealthGlyph.svelte'
  import { cronToProse } from '../../lib/cron'
  import {
    ariaSortFor,
    healthText,
    hasAnyLastRun,
    healthTitle,
    healthTone,
    lastRunText,
    nextRunLabel,
    scheduleJobsHref,
    type ScheduleRow,
    type ScheduleSortKey,
  } from '../../lib/scheduledModel'
  import { absolute } from '../../lib/time'
  import type { ScheduledPage } from './scheduledPage.svelte'

  let { page, narrow }: { page: ScheduledPage; narrow: boolean } = $props()

  type Col = { label: string; sort?: ScheduleSortKey }
  // The Last run column is only there when the API has a last run for at least one schedule: a column of
  // "never run" down every row is width spent on nothing.
  let showLast = $derived(hasAnyLastRun(page.all))
  let columns = $derived<Col[]>([
    { label: 'Name', sort: 'name' },
    { label: 'Cron', sort: 'schedule' },
    { label: 'Queue', sort: 'queue' },
    { label: 'Next run', sort: 'nextRun' },
    ...(showLast ? [{ label: 'Last run', sort: 'lastRun' as const }] : []),
    { label: 'Health', sort: 'health' as const },
    { label: 'Jobs' },
  ])

  const at = (ms: number) => absolute(new Date(ms))
  const hm = (ms: number) => new Date(ms).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false })
  const nextText = (row: ScheduleRow) => nextRunLabel(row, page.now, hm, at)

  function caret(sort: ScheduleSortKey): string {
    return page.view.sort === sort ? (page.view.dir === 'asc' ? '↑' : '↓') : ''
  }
</script>

{#snippet health(row: ScheduleRow)}
  {@const title = healthTitle(row, at)}
  <span class="health-badge health-{row.health}" data-tone={healthTone(row.health)} {title}>
    <HealthGlyph health={row.health} />
    {healthText(row)}{#if title}<span class="visually-hidden">. {title}</span>{/if}
  </span>
{/snippet}

{#snippet last(row: ScheduleRow)}
  {#if row.lastRun !== null}
    <span class="time" title={at(row.lastRun)}>{lastRunText(row.lastRun, page.now)}</span>
  {:else}
    <span class="muted" title="This schedule has not fired yet">never run</span>
  {/if}
{/snippet}

{#if narrow}
  {#if page.loading && !page.hasData}
    <ul class="cards" aria-busy="true" aria-label="Loading schedules">
      {#each Array.from({ length: 3 }) as _}<li class="card skeleton-card"></li>{/each}
    </ul>
  {:else}
    <ul class="cards" aria-label="Scheduled jobs">
      {#each page.shown as row (row.name)}
        <li class="card" data-health={row.health}>
          <div class="card-top">
            <span class="job-name">{row.name}</span>
            {@render health(row)}
          </div>
          <div class="cron-cell">
            <code>{row.schedule}</code>
            <span>{cronToProse(row.schedule)}</span>
          </div>
          <dl>
            <div><dt>Queue</dt><dd class="mono">{row.queue || '—'}</dd></div>
            <div><dt>Next run</dt><dd class="time">{nextText(row)}</dd></div>
            {#if showLast}<div><dt>Last run</dt><dd>{@render last(row)}</dd></div>{/if}
          </dl>
          <a class="view-jobs" href={scheduleJobsHref(row)} aria-label={`View jobs for ${row.name}`}>View jobs</a>
        </li>
      {/each}
    </ul>
  {/if}
{:else}
  <div class="table-scroll">
    <table class="scheduled-table" aria-label="Scheduled jobs">
      <thead>
        <tr>
          {#each columns as column}
            <th scope="col" aria-sort={column.sort ? ariaSortFor(column.sort, page.view) : undefined}>
              {#if column.sort}
                {@const key = column.sort}
                <button type="button" class="sort" onclick={() => page.sortBy(key)}>
                  <span>{column.label}</span>
                  <span class="sort-caret" aria-hidden="true">{caret(key)}</span>
                </button>
              {:else}
                {column.label}
              {/if}
            </th>
          {/each}
        </tr>
      </thead>
      <tbody>
        {#if page.loading && !page.hasData}
          {#each Array.from({ length: 3 }) as _}
            <tr class="skeleton-row">
              {#each columns as column, c}
                <td><span class="skeleton" style={`width:${c === 0 ? '50%' : '70%'}`}></span></td>
              {/each}
            </tr>
          {/each}
        {:else}
          {#each page.shown as row (row.name)}
            <tr data-health={row.health}>
              <td><span class="job-name">{row.name}</span></td>
              <td>
                <div class="cron-cell">
                  <code>{row.schedule}</code>
                  <span>{cronToProse(row.schedule)}</span>
                </div>
              </td>
              <td><span class="mono">{row.queue || '—'}</span></td>
              <td><span class="time">{nextText(row)}</span></td>
              {#if showLast}<td>{@render last(row)}</td>{/if}
              <td>{@render health(row)}</td>
              <td><a class="view-jobs" href={scheduleJobsHref(row)} aria-label={`View jobs for ${row.name}`}>View jobs</a></td>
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

  .scheduled-table {
    width: 100%;
    border-collapse: collapse;
    color: var(--fg-primary);
    font-size: var(--fs-body);
  }

  th {
    height: 36px;
    padding: 0 var(--sp-3);
    border-bottom: var(--border);
    color: var(--fg-secondary);
    font-size: var(--fs-micro);
    font-weight: var(--fw-label);
    letter-spacing: var(--tracking-caps);
    text-align: left;
    text-transform: uppercase;
    white-space: nowrap;
  }

  td {
    height: 56px;
    padding: var(--sp-2) var(--sp-3);
    border-bottom: var(--border);
    text-align: left;
    vertical-align: middle;
  }

  tbody tr:last-child td {
    border-bottom: 0;
  }

  .view-jobs {
    display: inline-flex;
    align-items: center;
    min-height: 24px;
    color: var(--accent-text);
    text-decoration: none;
    white-space: nowrap;
  }

  .view-jobs:hover {
    text-decoration: underline;
  }

  .view-jobs:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  @media (max-width: 639px) {
    .view-jobs {
      min-height: var(--ctl-touch);
    }
  }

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

  .sort-caret {
    min-width: 1ch;
    font-family: var(--font-mono);
  }

  .job-name {
    font-weight: var(--fw-head);
    overflow-wrap: anywhere;
  }

  .cron-cell {
    display: grid;
    gap: var(--sp-1);
  }

  .cron-cell code {
    width: max-content;
    max-width: 100%;
    padding: 1px var(--sp-2);
    border: var(--border);
    border-radius: var(--radius-input);
    background: var(--bg-sunken);
    color: var(--fg-primary);
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
    font-size: var(--fs-label);
    overflow-wrap: anywhere;
  }

  .cron-cell span,
  .muted {
    color: var(--fg-secondary);
  }

  .mono,
  .time,
  .muted {
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
  }

  .time {
    white-space: nowrap;
  }

  .health-badge {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-1);
    min-height: var(--sp-5);
    padding: 0 var(--sp-2);
    border: 1px solid transparent;
    border-radius: var(--radius-chip);
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
    font-size: var(--fs-label);
    line-height: 1;
    white-space: nowrap;
  }

  .health-ok {
    color: var(--fg-secondary);
  }

  .health-never {
    border-color: color-mix(in srgb, var(--sig-danger) 55%, transparent);
    background: var(--sig-danger-bg);
    color: var(--sig-danger);
  }

  .health-overdue {
    border-color: color-mix(in srgb, var(--sig-warn) 55%, transparent);
    background: var(--sig-warn-bg);
    color: var(--sig-warn);
  }

  .skeleton-row td {
    height: 56px;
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

  .card[data-health='never'] {
    border-color: color-mix(in srgb, var(--sig-danger) 45%, var(--hairline));
  }

  .card[data-health='overdue'] {
    border-color: color-mix(in srgb, var(--sig-warn) 45%, var(--hairline));
  }

  .skeleton-card {
    min-height: 148px;
    background: var(--skeleton);
  }

  .card-top {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-3);
    min-height: var(--ctl-md);
  }

  dl {
    display: grid;
    gap: var(--sp-1);
    margin: 0;
  }

  dl > div {
    display: flex;
    justify-content: space-between;
    gap: var(--sp-3);
    min-height: var(--sp-6);
  }

  dt {
    flex: none;
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  dd {
    margin: 0;
    min-width: 0;
    font-size: var(--fs-label);
    text-align: right;
    overflow-wrap: anywhere;
  }

</style>
