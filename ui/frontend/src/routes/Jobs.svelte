<script lang="ts">
  import { onMount } from 'svelte'
  import Button from '../lib/components/Button.svelte'
  import ConfirmDialog from '../lib/components/ConfirmDialog.svelte'
  import PageHeader from '../lib/components/PageHeader.svelte'
  import { ageRuleFor } from '../lib/ageHeat'
  import { friendlyError } from '../lib/loadError'
  import { absolute } from '../lib/time'
  import ActiveChips from './jobs/ActiveChips.svelte'
  import JobsBulkBar from './jobs/JobsBulkBar.svelte'
  import FailureSummary from './jobs/FailureSummary.svelte'
  import JobsFilters from './jobs/JobsFilters.svelte'
  import JobsPresets from './jobs/JobsPresets.svelte'
  import JobsTable from './jobs/JobsTable.svelte'
  import ShortcutsHelp from './jobs/ShortcutsHelp.svelte'
  import { attachJobsKeys } from './jobs/jobsKeys'
  import { createJobsPage } from './jobs/jobsPage.svelte'

  let { navigate }: { navigate: (path: string) => void } = $props()

  // The route renders; jobsPage.svelte.ts decides. Filters live in the URL hash.
  const page = createJobsPage((path) => navigate(path))
  page.mount()

  let narrow = $state(window.matchMedia('(max-width: 639px)').matches)
  let helpOpen = $state(false)
  let infoOpen = $state(false)
  // The opt-in inside the bulk delete confirm; it never carries over to the next confirm.
  let includeActive = $state(false)
  $effect(() => { if (!page.confirm) includeActive = false })

  onMount(() => {
    const query = window.matchMedia('(max-width: 639px)')
    const onChange = () => { narrow = query.matches }
    query.addEventListener('change', onChange)
    const detach = attachJobsKeys({
      onSelect: (id) => page.toggleRow(id),
      onHelp: () => { helpOpen = true },
      onClear: page.dismissSelection,
      hasSelection: () => page.selected.size > 0,
    })
    return () => {
      query.removeEventListener('change', onChange)
      detach()
    }
  })

  let confirm = $derived(page.confirm)
</script>

<div class="jobs-page" class:has-selection={page.selected.size > 0}>
  <PageHeader title="Jobs" />

  <JobsPresets {page} />
  <JobsFilters {page} {narrow} />
  <ActiveChips {page} {narrow} />
  <FailureSummary {page} />

  <JobsBulkBar {page} />

  {#if !narrow}
    <div class="table-meta">
      <button
        type="button"
        class="info-btn"
        aria-label="About sorting and age colours"
        aria-expanded={infoOpen}
        title="Sortable columns sort the full result set (Duration is computed and not sortable)."
        onclick={() => { infoOpen = !infoOpen }}
      ><span aria-hidden="true">i</span></button>
      {#if infoOpen}
        <div class="info-pop" data-testid="info-pop" role="note">
          <p>Sortable columns sort the full result set (Duration is computed and not sortable).</p>
          <p>Age: {ageRuleFor('pending').note} {ageRuleFor('running').note}</p>
        </div>
      {/if}
      <button type="button" class="help-btn" aria-label="Keyboard shortcuts" onclick={() => { helpOpen = true }}><kbd>?</kbd> Shortcuts</button>
    </div>
  {/if}

  {#if page.error && page.hasData}
    {@const friendly = friendlyError(page.error)}
    <div class="error" role="alert">
      <span>{friendly.summary}
        {#if friendly.detail}<details class="detail"><summary>Details</summary><code>{friendly.detail}</code></details>{/if}
      </span>
      <Button variant="secondary" size="sm" onclick={() => void page.reload()}>Retry</Button>
    </div>
  {/if}

  <JobsTable {page} {narrow} />

  {#if page.hasData && !page.loading && page.total > 0}
    <div class="pagination">
      <span>Showing {page.rangeStart}-{page.rangeEnd} of {page.total}</span>
      <div class="pagination-buttons">
        <Button variant="secondary" disabled={page.filter.page <= 1} onclick={() => page.goToPage(page.filter.page - 1)}>Previous</Button>
        <span class="page-info">Page {page.filter.page} of {page.totalPages}</span>
        <Button variant="secondary" disabled={page.filter.page >= page.totalPages} onclick={() => page.goToPage(page.filter.page + 1)}>Next</Button>
      </div>
    </div>
  {/if}

  {#if helpOpen}
    <ShortcutsHelp onClose={() => { helpOpen = false }} />
  {/if}

  {#if confirm?.kind === 'cancel'}
    <ConfirmDialog
      title="Cancel running job"
      body="Cancel this running job? This interrupts the handler cooperatively by cancelling its context; handlers that ignore context are not force-killed."
      blastRadius={`Requests cooperative cancellation for ${confirm.id}. The handler may continue if it ignores context cancellation.`}
      confirmWord="CANCEL"
      confirmLabel="Cancel job"
      onConfirm={page.confirmSingle}
      onCancel={page.cancelConfirm}
    />
  {:else if confirm?.kind === 'delete'}
    <ConfirmDialog
      title="Delete job"
      body="Delete this job permanently?"
      blastRadius={`Permanently deletes job ${confirm.id}. This cannot be undone.`}
      confirmWord="DELETE"
      confirmLabel="Delete job"
      onConfirm={page.confirmSingle}
      onCancel={page.cancelConfirm}
    />
  {:else if confirm?.kind === 'requeue'}
    <ConfirmDialog
      title="Requeue dead-lettered job"
      body="Requeue this dead-lettered job? This clears the dead-letter state and replays the job FROM SCRATCH: its saved checkpoints are deleted, so every step runs again — including steps that already succeeded. If a completed step had an external side effect, such as a charge or an email, it happens again unless the handler is idempotent. The CLI sdj dlq requeue command does exactly the same thing."
      blastRadius={`Requeues ${confirm.id}. Deletes its saved checkpoints — already-completed steps will run again.`}
      confirmWord="REQUEUE"
      confirmLabel="Requeue"
      onConfirm={page.confirmSingle}
      onCancel={page.cancelConfirm}
    />
  {:else if confirm?.kind === 'bulk-delete'}
    {@const c = confirm}
    {@const target = includeActive ? [...c.ids, ...c.activeIds] : c.ids}
    {@const sc = page.scopeOf(target)}
    {@const held = page.scopeOf(c.activeIds)}
    {@const nRunning = held.scope.byStatus.find(([st]) => st === 'running')?.[1] ?? 0}
    {@const nOther = c.activeIds.length - nRunning}
    {@const heldKinds = [...new Set([...held.scope.byStatus.map(([st]) => st), ...(held.scope.unknown ? ['in a state we cannot read'] : [])])].join(' or ')}
    {@const nothing = target.length === 0}
    {@const titleBreak = sc.scope.byStatus.length <= 2 && sc.scope.unknown === 0}
    <!-- One title rule: up to two distinct statuses are named in the title (and then not repeated in
         the bullets); with more, the title is just the count and the bullets carry the breakdown. -->
    <ConfirmDialog
      title={nothing ? 'Nothing to delete' : titleBreak ? `Delete ${sc.scope.noun} permanently` : `Delete ${target.length} ${target.length === 1 ? 'job' : 'jobs'} permanently`}
      body={nothing
        ? `${c.activeIds.length === 1 ? 'The selected job is' : `All ${c.activeIds.length} selected jobs are`} ${heldKinds}; nothing to delete.`
        : `Removes the jobs and their saved checkpoints. This cannot be undone. Job states are checked when you confirm; the server does not re-check them.${c.frozenAt ? ` The list is frozen at ${absolute(c.frozenAt)}: rows may have changed since.` : ''}`}
      confirmWord={String(target.length)}
      confirmLabel={`Delete ${target.length}`}
      hideConfirm={nothing}
      busy={page.bulkBusy}
      onConfirm={() => page.confirmBulk(includeActive)}
      onCancel={page.cancelConfirm}
    >
      {#if !nothing}
        <ul class="scope" data-testid="delete-scope">
          {#if !titleBreak}<li>{sc.scope.byStatus.map(([st, n]) => `${n} ${st}`).join(', ')}{sc.scope.unknown ? `, ${sc.scope.unknown} not shown` : ''}</li>{/if}
          {#if sc.queues.length > 0}<li>{sc.queues.length === 1 ? 'Queue' : 'Queues'}: {sc.queues.join(', ')}</li>{/if}
          {#if sc.types.length > 0}<li>{sc.typeCount === 1 ? 'Type' : 'Types'}: {sc.types.join(', ')}{sc.typeCount > sc.types.length ? ` +${sc.typeCount - sc.types.length} more` : ''}</li>{/if}
        </ul>
      {/if}
      {#if c.activeIds.length > 0}
        <div class="excluded" data-testid="active-excluded">
          {#if !nothing}<p>{c.activeSummary} {c.activeIds.length === 1 ? 'job is' : 'jobs are'} excluded.</p>{/if}
          <label class="optin">
            <input type="checkbox" bind:checked={includeActive} />
            <span>Also delete {[
              ...(nRunning > 0 ? [`${nRunning} running (their workers may still be mid-run)`] : []),
              ...(nOther > 0 ? [`${nOther} ${held.scope.unknown ? 'paused, waiting, retrying or unreadable' : 'paused, waiting or retrying'}`] : []),
            ].join(' and ')}</span>
          </label>
        </div>
      {/if}
    </ConfirmDialog>
  {:else if confirm?.kind === 'bulk-retry'}
    {@const n = confirm.ids.length}
    <ConfirmDialog
      title={`Retry ${page.scope.noun}`}
      body={`Retrying restarts each job from the beginning: saved checkpoints are cleared, so every step runs again, including steps that already succeeded and anything with an external side effect. Dead-lettered jobs are requeued the same way. Jobs that are not failed or cancelled are skipped and reported.${confirm.frozenAt ? ` The list is frozen at ${absolute(confirm.frozenAt)}: rows may have changed since.` : ''}`}
      blastRadius={`Requeues up to ${n} ${n === 1 ? 'job' : 'jobs'} and clears their saved checkpoints.`}
      confirmWord="REQUEUE"
      confirmLabel={`Retry ${n}`}
      busy={page.bulkBusy}
      onConfirm={() => page.confirmBulk()}
      onCancel={page.cancelConfirm}
    />
  {/if}
</div>

<style>
  .jobs-page {
    display: grid;
    gap: var(--sp-3);
    min-width: 0;
  }

  .table-meta {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-2);
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  /* Room for the fixed bulk bar on phones so it never covers the last card. */
  @media (max-width: 639px) {
    .has-selection {
      padding-bottom: calc(var(--bulk-bar-h, 120px) + var(--chrome-h) + var(--sp-6));
    }
  }

  /* Anything scrolled into view (focus, j/k) keeps clear of the sticky ticker and the bulk bar:
     above on wide screens, below on phones where the bar is fixed to the bottom. */
  :global(html:has(.jobs-page)) {
    scroll-padding-top: calc(var(--chrome-h) + var(--bulk-bar-h, 0px) + var(--sp-4));
  }

  @media (max-width: 639px) {
    :global(html:has(.jobs-page)) {
      scroll-padding-top: calc(var(--chrome-h) + var(--sp-4));
      scroll-padding-bottom: calc(var(--bulk-bar-h, 0px) + var(--chrome-h) + var(--sp-4));
    }
  }

  .info-pop {
    flex-basis: 100%;
    order: 3;
    display: grid;
    gap: var(--sp-1);
    padding: var(--sp-2) var(--sp-3);
    border: var(--border);
    border-radius: var(--radius-input);
    background: var(--bg-raised);
    color: var(--fg-secondary);
  }

  .info-pop p {
    margin: 0;
  }

  .scope {
    display: grid;
    gap: var(--sp-1);
    margin: 0;
    padding-left: var(--sp-5);
    color: var(--fg-primary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
  }

  .excluded {
    display: grid;
    gap: var(--sp-2);
    padding: var(--sp-3);
    border: 1px solid var(--sig-warn);
    border-radius: var(--radius-input);
    background: color-mix(in srgb, var(--sig-warn) 10%, var(--bg-raised));
    font-size: var(--fs-label);
  }

  .excluded p {
    margin: 0;
    color: var(--fg-primary);
  }

  .optin {
    display: flex;
    align-items: flex-start;
    gap: var(--sp-2);
    cursor: pointer;
  }

  @media (max-width: 639px) {
    .optin {
      align-items: center;
      min-height: var(--ctl-touch);
      padding: var(--sp-1) 0;
    }

    .optin input {
      width: 22px;
      height: 22px;
      flex: none;
    }
  }

  /* Native checkboxes draw a near-invisible edge on the dark amber panel: own the border. */
  .optin input {
    appearance: none;
    flex: none;
    width: 18px;
    height: 18px;
    margin: 2px 0 0;
    border: 2px solid var(--input-border);
    border-radius: var(--radius-sm, 4px);
    background: var(--input-bg, var(--bg-raised));
    display: inline-grid;
    place-content: center;
  }

  .optin input:checked {
    border-color: var(--sig-danger);
    background: var(--sig-danger);
  }

  .optin input:checked::after {
    content: '';
    width: 5px;
    height: 9px;
    margin-top: -2px;
    border: solid var(--bg-base);
    border-width: 0 2px 2px 0;
    transform: rotate(45deg);
  }

  .info-btn {
    display: inline-grid;
    place-items: center;
    width: 24px;
    height: 24px;
    padding: 0;
    border: var(--border-strong);
    border-radius: var(--radius-round);
    background: transparent;
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    cursor: help;
  }

  .info-btn:hover {
    color: var(--fg-primary);
  }

  .info-btn:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  .help-btn {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-2);
    min-height: 24px;
    padding: 0 var(--sp-2);
    border: 0;
    border-radius: var(--radius-input);
    background: transparent;
    color: var(--fg-secondary);
    font: inherit;
    cursor: pointer;
  }

  .help-btn:hover {
    color: var(--fg-primary);
  }

  .help-btn:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 1px;
  }

  kbd {
    padding: 0 var(--sp-1);
    border: var(--border-strong);
    border-radius: var(--radius-sm);
    background: var(--bg-sunken);
    font-family: var(--font-mono);
  }

  .detail summary {
    min-height: 24px;
    cursor: pointer;
  }

  .detail code {
    display: block;
    overflow-wrap: anywhere;
    font-family: var(--font-mono);
  }

  .error {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-3);
    padding: var(--sp-3);
    border: 1px solid var(--sig-danger);
    border-radius: var(--radius-input);
    background: var(--sig-danger-bg);
    color: var(--sig-danger);
  }

  .pagination {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: var(--sp-3);
    color: var(--fg-secondary);
  }

  .pagination-buttons {
    display: flex;
    gap: var(--sp-2);
    align-items: center;
  }

  .page-info {
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
  }

  @media (max-width: 767px) {
    .pagination {
      align-items: flex-start;
      flex-direction: column;
    }
  }
</style>
