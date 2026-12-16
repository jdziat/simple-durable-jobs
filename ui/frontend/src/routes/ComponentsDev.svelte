<script lang="ts">
  import { onDestroy } from 'svelte'
  import AreaChart from '../lib/components/AreaChart.svelte'
  import AgeHeat from '../lib/components/AgeHeat.svelte'
  import Button from '../lib/components/Button.svelte'
  import ConfirmDialog from '../lib/components/ConfirmDialog.svelte'
  import CopyButton from '../lib/components/CopyButton.svelte'
  import DataTable, { type Column } from '../lib/components/DataTable.svelte'
  import Duration from '../lib/components/Duration.svelte'
  import EmptyState from '../lib/components/EmptyState.svelte'
  import Input from '../lib/components/Input.svelte'
  import Select from '../lib/components/Select.svelte'
  import MetricCard from '../lib/components/MetricCard.svelte'
  import PageHeader from '../lib/components/PageHeader.svelte'
  import Pager from '../lib/components/Pager.svelte'
  import NavRail from '../lib/components/NavRail.svelte'
  import SegmentedControl from '../lib/components/SegmentedControl.svelte'
  import Ticker from '../lib/components/Ticker.svelte'
  import ToastCard from '../lib/components/ToastCard.svelte'
  import RelativeTime from '../lib/components/RelativeTime.svelte'
  import Sparkline from '../lib/components/Sparkline.svelte'
  import StatusBadge from '../lib/components/StatusBadge.svelte'
  import { toast } from '../lib/stores/toast.svelte'

  const statuses = ['pending', 'running', 'completed', 'failed', 'dead-lettered', 'cancelled', 'paused', 'waiting', 'retrying']
  const now = Date.now()
  interface Row {
    id: string
    status: string
    count: number
  }

  const columns: Column[] = [
    { key: 'id', label: 'ID' },
    { key: 'status', label: 'Status' },
    { key: 'count', label: 'Count', align: 'right', sortable: true },
  ]
  const rows = [
    { id: 'job-alpha', status: 'running', count: 12 },
    { id: 'job-beta', status: 'failed', count: 2 },
  ]
  const themes = ['dark', 'light'] as const
  const variants = ['primary', 'secondary', 'ghost', 'destructive'] as const
  const periods = ['1h', '24h', '7d']
  let period = $state('24h')
  let inputValue = $state('')
  let selectValue = $state('24h')
  let railPath = $state('/jobs')
  const railStates = [
    { name: 'no badges', counts: { failed: 0, pausedQueues: 0 }, expanded: false },
    { name: '7 failed', counts: { failed: 7, pausedQueues: 0 }, expanded: false },
    { name: '2 paused', counts: { failed: 0, pausedQueues: 2 }, expanded: false },
    { name: '128 failed, capped', counts: { failed: 128, pausedQueues: 1 }, expanded: false },
    { name: 'expanded', counts: { failed: 7, pausedQueues: 2 }, expanded: true },
  ]
  // The pager's states. The pager keeps no page of its own, so the demo owns one; "sample" is the live one.
  let pagerPage = $state(3)
  const pagerStates = [
    { name: 'first page', page: 1, total: 133 },
    { name: 'last page', page: 7, total: 133 },
    { name: 'busy', page: 3, total: 133, busy: true },
  ]
  let showDialog = $state(false)
  let liveMetricValue = $state(41)
  const liveMetricInterval = setInterval(() => {
    liveMetricValue += 1
  }, 1400)

  onDestroy(() => {
    clearInterval(liveMetricInterval)
  })
</script>

<section class="components-dev">
  <PageHeader title="Component gallery" subtitle="Every shared component in both themes. Hover, press and Tab to reach interaction states." />
  <p class="note">
    Static previews render in both themes side by side. Components that poll or write the document (ticker, clock, live
    deltas, nav rail) render once in the live section, so only one timer runs.
  </p>

  <div class="panes">
    {#each themes as t}
      <div class="pane" data-theme={t} data-testid={`pane-${t}`}>
        <h3 class="pane-title">{t} theme</h3>
        {@render themed(t)}
      </div>
    {/each}
  </div>

  <div class="panel live" data-testid="live-section">
    <h3>Live components (rendered once, follow the page theme)</h3>
    <p class="section-note">These keep timers or touch the document, so they are not duplicated per theme.</p>
    <div class="cluster">
      <MetricCard label="Live delta" value={liveMetricValue} sub="delta-flash demo" />
    </div>
    <div class="cluster">
      <RelativeTime ts={now - 245000} mode="rel" live />
      <RelativeTime mode="clock" live />
      <Duration from={now - 65000} />
    </div>
    <div class="live-stack">
      <section class="live-block" aria-label="Ticker demo">
        <h4 class="live-label">Ticker <span>theme + density toggles</span></h4>
        <div class="frame" data-testid="ticker-frame">
          <Ticker />
        </div>
      </section>
      <section class="live-block" aria-label="NavRail demo">
        <h4 class="live-label">NavRail <span>links, rail toggle, active / hover / focus</span></h4>
        <div class="frame frame-row" data-testid="rail-frame">
          <div class="frame-body">
            <NavRail currentPath={railPath} isActive={(p) => p === railPath} label="Primary (gallery demo)" counts={{ failed: 7, pausedQueues: 2 }} />
          </div>
          <div class="frame-content" aria-hidden="true">
            <span class="ph ph-title"></span>
            <span class="ph ph-line"></span>
            <span class="ph ph-line short"></span>
            <span class="ph ph-block"></span>
          </div>
        </div>
      </section>
      <section class="live-block" aria-label="NavRail badge states">
        <h4 class="live-label">NavRail badges <span>none, failed only, paused only, capped, expanded</span></h4>
        <div class="rail-states" data-testid="rail-states">
          {#each railStates as state (state.name)}
            <div class="rail-state">
              <span class="rail-state-name">{state.name}</span>
              <div class="frame frame-row">
                <div class="frame-body">
                  <NavRail currentPath="/queues" isActive={(p) => p === '/queues'} label={`Primary (${state.name})`} counts={state.counts} startExpanded={state.expanded} />
                </div>
              </div>
            </div>
          {/each}
        </div>
      </section>
    </div>
  </div>
</section>

{#snippet themed(theme: string)}
  <div class="panel">
    <h3>Page header</h3>
    <p class="section-note">The live page title is the only h1 on a route; samples here render as h3. Title row height is fixed so the baseline matches on every route.</p>
    <div class="header-demos">
      <PageHeader level={3} title="Jobs" />
      <PageHeader
        level={3}
        title="GenerateReport"
        subtitle="Queue reports, 3 attempts"
        breadcrumbs={[{ label: 'Jobs', href: '#/jobs' }, { label: '9f3a1c2e', mono: true }]}
      >
        {#snippet after()}<StatusBadge status="failed" size="md" />{/snippet}
        {#snippet actions()}
          <Button variant="secondary" size="sm">Retry</Button>
          <Button variant="destructive" size="sm">Delete</Button>
        {/snippet}
      </PageHeader>
    </div>
  </div>

  <div class="panel">
    <h3>Status badge</h3>
    <p class="section-note">Non-interactive; the label carries the status and colour is redundant.</p>
    <div class="cluster">
      {#each statuses as status}
        <StatusBadge {status} class={status === 'paused' ? 'badge-paused' : ''} />
      {/each}
    </div>
    <div class="cluster">
      {#each statuses as status}
        <StatusBadge {status} size="md" />
      {/each}
      <StatusBadge status="unknown-status" />
    </div>
  </div>

  <div class="panel">
    <h3>Metric card</h3>
    <p class="section-note">Link cards have hover, active and focus states; static cards have none.</p>
    <div class="grid">
      <MetricCard label="Failed" value={5} status="failed" dominant sub="danger + link" href="#/jobs?status=failed" />
      <MetricCard label="Failed" value={5} status="failed" dominant sub="danger, static" />
      <MetricCard label="Completed" value={128} sub="static" />
      <MetricCard label="Running" value={4} sub="link" href="#/jobs?status=running" />
      <MetricCard label="Active workers" value={0} sub="zero value" />
    </div>
  </div>

  <div class="panel">
    <h3>Button</h3>
    <p class="section-note">One row per variant: default, icon, small, disabled, loading.</p>
    {#each variants as variant}
      <div class="cluster row">
        <span class="row-label">{variant}</span>
        <Button {variant}>Default</Button>
        <Button {variant} icon="retry">Icon</Button>
        <Button {variant} size="sm">Small</Button>
        <Button {variant} disabled>Disabled</Button>
        <Button {variant} loading>Loading</Button>
      </div>
    {/each}
    <div class="cluster row">
      <span class="row-label">other</span>
      <CopyButton text="job-alpha" />
      <Button variant="secondary" onclick={() => toast.push({ kind: 'info', msg: 'sample toast' })}>Push toast</Button>
      <Button variant="destructive" onclick={() => { showDialog = true }}>Open confirm</Button>
    </div>
  </div>

  <div class="panel">
    <h3>Segmented control</h3>
    <p class="section-note">Arrow keys move the selection; the disabled control has no tab stop.</p>
    <div class="cluster">
      <span class="variant-label">live</span>
      <SegmentedControl options={periods} value={period} onChange={(v) => { period = v }} />
      <span class="variant-label">disabled</span>
      <SegmentedControl options={periods} value="24h" onChange={() => {}} disabled />
    </div>
  </div>

  <div class="panel">
    <h3>Input and select</h3>
    <p class="section-note">Default, filled, invalid and disabled; hover and focus-visible are live.</p>
    <div class="cluster">
      <span class="variant-label">default</span>
      <Input bind:value={inputValue} placeholder="Filter by name..." label="Filter by name" />
      <span class="variant-label">filled</span>
      <Input value="emails.send" label="Filled input" />
      <span class="variant-label">invalid</span>
      <Input value="bad value" invalid label="Invalid input" />
      <span class="variant-label">disabled</span>
      <Input value="" placeholder="Unavailable" disabled label="Disabled input" />
    </div>
    <div class="cluster">
      <span class="variant-label">select</span>
      <Select bind:value={selectValue} options={periods} label="Period" />
      <span class="variant-label">invalid</span>
      <Select value="1h" options={periods} invalid label="Invalid period" />
      <span class="variant-label">disabled</span>
      <Select value="1h" options={periods} disabled label="Disabled period" />
    </div>
  </div>

  <div class="panel">
    <h3>Pager</h3>
    <p class="section-note">Shown above and below a list. Type a page and press Enter, Go or leave the box; anything that is not 1 to N is refused with a hint.</p>
    <div class="pager-demos" data-testid="pager-states">
      <span class="variant-label">default (live: top and bottom share one page)</span>
      <Pager position="top" context={`${theme} default`} page={pagerPage} total={133} onGo={(p) => { pagerPage = p }} />
      <Pager position="bottom" context={`${theme} default`} page={pagerPage} total={133} onGo={(p) => { pagerPage = p }} />
      {#each pagerStates as state (state.name)}
        <span class="variant-label">{state.name}</span>
        <Pager position="top" context={`${theme} ${state.name}`} page={state.page} total={state.total} busy={state.busy ?? false} onGo={() => {}} />
      {/each}
      <span class="variant-label">single page (list that hides its controls: the top copy is absent, the bottom is the range)</span>
      <Pager position="bottom" context={`${theme} single page`} page={1} total={12} quietSingle onGo={() => {}} />
      <span class="variant-label">invalid entry hint (type 0, 8 or abc in the box and press Enter)</span>
      <Pager position="top" context={`${theme} invalid entry`} page={3} total={133} onGo={() => {}} />
    </div>
  </div>

  <div class="panel">
    <h3>Toast</h3>
    <p class="section-note">ok and info use role=status, error uses role=alert.</p>
    <div class="stack">
      <ToastCard kind="ok" msg="Retried 3 jobs" onDismiss={() => {}} />
      <ToastCard kind="info" msg="Queue emails paused" onDismiss={() => {}} />
      <ToastCard kind="err" msg="Delete failed: job is running" onDismiss={() => {}} />
      <ToastCard kind="ok" msg="Job deleted" onUndo={() => {}} onDismiss={() => {}} />
    </div>
  </div>

  <div class="panel">
    <h3>Data table</h3>
    <p class="section-note">Rows, loading and empty states.</p>
    {#snippet cell(row: Row, column: Column)}
      {#if column.key === 'status'}
        <StatusBadge status={row.status} />
      {:else}
        {String((row as unknown as Record<string, string | number>)[column.key] ?? '')}
      {/if}
    {/snippet}
    <DataTable {columns} {rows} loading={false} rowKey={(row) => row.id} onRowClick={(row) => toast.push({ kind: 'info', msg: `row ${row.id}` })} {cell} />
    <DataTable {columns} rows={[]} loading={true} rowKey={(row) => row.id} {cell} />
    {#snippet empty()}
      <EmptyState title="Nothing scheduled" hint="Create a scheduled job to see it here." code="queue.Schedule()" />
    {/snippet}
    <DataTable {columns} rows={[]} loading={false} rowKey={(row) => row.id} emptyState={empty} {cell} />
  </div>

  <div class="panel">
    <h3>Time</h3>
    <p class="section-note">Static relative time and age heat.</p>
    <div class="cluster">
      <RelativeTime ts={now - 245000} mode="rel" />
      <RelativeTime ts={now - 245000} mode="both" />
      <AgeHeat ts={now - 30000} />
      <AgeHeat ts={now - 180000} />
      <AgeHeat ts={now - 700000} />
    </div>
  </div>

  <div class="panel">
    <h3>Charts</h3>
    <p class="section-note">Data, empty, single point and extreme range.</p>
    <Sparkline data={[1, 4, 2, 8, 5, 9]} />
    <AreaChart completed={[2, 5, 9, 8, 13]} failed={[0, 1, 0, 2, 1]} period="24h" />
    <AreaChart completed={[]} failed={[]} period="1h" />
    <AreaChart completed={[5]} failed={[1]} period="7d" />
    <AreaChart completed={[1, 1000, 2500000]} failed={[0, 5000, 3]} period="7d" />
  </div>

  <EmptyState title="Empty state" hint="The shared empty component carries the .empty hook." code="queue.Enqueue()" />
{/snippet}

{#if showDialog}
  <ConfirmDialog
    title="Delete sample"
    body="This shows the typed confirmation path."
    blastRadius="permanently deletes the sample row"
    confirmWord="DELETE"
    confirmLabel="Delete"
    onCancel={() => { showDialog = false }}
    onConfirm={() => { showDialog = false; toast.push({ kind: 'ok', msg: 'confirmed' }) }}
  />
{/if}

<style>
  .components-dev {
    display: grid;
    gap: var(--sp-4);
  }

  .note {
    max-width: 72ch;
    color: var(--fg-secondary);
  }

  .components-dev {
    min-width: 0;
  }

  /* Stacked by default; side by side from 1200px, where each pane still fits its widest row. */
  .panes {
    display: grid;
    grid-template-columns: minmax(0, 1fr);
    gap: var(--sp-4);
    align-items: start;
  }

  @media (min-width: 1200px) {
    .panes {
      grid-template-columns: repeat(2, minmax(0, 1fr));
    }
  }

  .section-note {
    margin: calc(var(--sp-2) * -1) 0 var(--sp-3);
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  .variant-label {
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
  }

  /* Each pane re-declares the surface so it reads as its own theme. */
  .pane {
    display: grid;
    gap: var(--sp-6);
    min-width: 0;
    padding: var(--sp-4);
    border: var(--border-strong);
    border-radius: var(--radius-panel);
    background: var(--bg-base);
    color: var(--fg-primary);
  }

  /* Cap content width so wide viewports do not stretch rows into empty space. */
  .pane > :global(*) {
    width: 100%;
    max-width: 640px;
  }

  .pane-title {
    margin: 0;
    color: var(--fg-primary);
    font-size: var(--fs-section);
    text-transform: capitalize;
  }

  h3 {
    margin-bottom: var(--sp-3);
    color: var(--fg-secondary);
    font-size: var(--fs-label);
    letter-spacing: var(--tracking-caps);
    text-transform: uppercase;
  }

  .panel {
    min-width: 0;
    padding: var(--sp-4);
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    box-shadow: inset 0 1px 0 var(--inset-sheen);
  }

  .cluster {
    display: flex;
    flex-wrap: wrap;
    gap: var(--sp-2);
    align-items: center;
  }

  .cluster + .cluster {
    margin-top: var(--sp-2);
  }

  .row-label {
    min-width: var(--sp-16);
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
  }

  .pager-demos {
    display: grid;
    gap: var(--sp-2);
    min-width: 0;
  }

  .stack {
    display: grid;
    gap: var(--sp-2);
    max-width: 360px;
  }

  .grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(min(100%, 10rem), 1fr));
    gap: var(--sp-3);
  }

  /* Contain the real shell components in a bounded frame. */
  .frame {
    overflow: hidden;
    border: var(--border);
    border-radius: var(--radius-panel);
  }

  .frame :global(.ticker) {
    position: static;
  }

  .header-demos {
    display: grid;
    gap: var(--sp-6);
  }

  .rail-states {
    display: flex;
    flex-wrap: wrap;
    gap: var(--sp-6);
  }

  .rail-state {
    display: grid;
    gap: var(--sp-2);
  }

  .rail-state-name {
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
  }

  .live-stack {
    display: grid;
    gap: var(--sp-4);
    margin-top: var(--sp-4);
  }

  .live-block {
    display: grid;
    gap: var(--sp-4);
    min-width: 0;
  }

  .live-label {
    margin: 0;
    color: var(--fg-primary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    font-weight: var(--fw-label);
  }

  .live-label span {
    margin-left: var(--sp-2);
    color: var(--fg-secondary);
    font-weight: 400;
  }

  .frame {
    background: var(--bg-base);
  }

  .frame-row {
    display: flex;
    align-items: stretch;
  }

  .frame-body {
    position: relative;
    flex: none;
    min-height: calc(var(--chrome-h) * 5);
  }

  /* Placeholder page content so the rail reads as a rail beside a page. */
  .frame-content {
    display: grid;
    flex: 1;
    align-content: start;
    gap: var(--sp-3);
    min-width: 0;
    padding: var(--sp-4);
  }

  .ph {
    display: block;
    height: 10px;
    border-radius: var(--radius-input);
    background: var(--hairline-strong);
  }

  .ph-title { width: 30%; height: 16px; }
  .ph-line { width: 80%; }
  .ph-line.short { width: 55%; }
  .ph-block { width: 100%; height: 56px; background: var(--bg-raised); border: var(--border); }

  @media (min-width: 768px) {
    .frame-body :global(.nav-rail) {
      position: static;
      height: calc(var(--chrome-h) * 5);
    }
  }

  @media (max-width: 767px) {
    .frame-body :global(.nav-rail),
    .frame-body :global(.nav-rail.expanded) {
      position: static;
    }
  }
</style>
