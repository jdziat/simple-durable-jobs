<script lang="ts">
  import Button from '../../lib/components/Button.svelte'
  import CopyButton from '../../lib/components/CopyButton.svelte'
  import PageHeader, { type Crumb } from '../../lib/components/PageHeader.svelte'
  import StaleChip from '../../lib/components/StaleChip.svelte'
  import StatusBadge from '../../lib/components/StatusBadge.svelte'
  import { isPlainClick } from '../../lib/backNav'
  import { shortId } from '../../lib/pageTitle'
  import { icons } from '../../lib/icons'
  import { restartCaption, restartRisk } from './jobModel'
  import type { JobPage } from './jobPage.svelte'

  let { page }: { page: JobPage } = $props()

  let job = $derived(page.job)
  let title = $derived(job ? job.type || '—' : page.notFound ? 'Job not found' : page.error ? "Couldn't load this job" : `Job ${shortId(page.id)}`)
  // True for THIS job: nothing to clear when it never started or has no checkpoints.
  let caption = $derived(job ? restartCaption(job, page.checkpoints.length) : '')
  // The long variant is a real warning (something will be cleared): it gets the weight; "Restarts the job." stays quiet.
  let risky = $derived(job ? restartRisk(job, page.checkpoints.length) : false)
  let hasRestart = $derived(page.actions.some((a) => a.kind === 'retry' || a.kind === 'requeue'))
  const noteId = 'restart-note'

  // "Jobs" goes back through history when the list is right behind this page (filters and
  // scroll come back as they were); otherwise it opens the list with the filters last seen.
  let crumbs = $derived<Crumb[]>(
    page.crumbs.map((c) => ({
      label: c.label,
      href: c.href,
      mono: c.mono,
      onclick: c.back
        ? (event: MouseEvent) => {
            if (!isPlainClick(event)) return
            event.preventDefault()
            page.goBack()
          }
        : undefined,
    })),
  )
</script>

<PageHeader {title} breadcrumbs={crumbs} frozenScope="This job">
  {#snippet after()}
    {#if job}<StatusBadge status={page.status} size="md" />{/if}
  {/snippet}
  {#snippet status()}
    <!-- Stale data is a state of the page, so it lives in the header's reserved slot: it moves nothing. -->
    {#if page.refreshFailed}
      <StaleChip testid="job-stale" since={page.lastUpdated} onReload={() => page.reload()} />
    {/if}
  {/snippet}
  {#snippet meta()}
    {#if job}
      <div class="header-id">
        <span class="full-id">{job.id}</span>
        <CopyButton text={job.id} label="Copy job id" title="Copy job id (c)" touch />
      </div>
    {/if}
  {/snippet}
  {#snippet actions()}
    {#if job}
      <!-- The buttons are one row; what a restart will do to THIS job is a line UNDER the pair, so it never sits
           between Retry and Delete (reading "Retry ... Delete" with a sentence in the middle invites the wrong click). -->
      <div class="action-stack">
        <div class="action-row">
          {#each page.actions as action (action.kind)}
            <span class="action" title={action.hint}>
              <Button
                variant={action.variant}
                size="sm"
                touch
                class={action.className}
                disabled={page.acting !== null}
                describedby={action.kind === 'retry' || action.kind === 'requeue' ? noteId : undefined}
                onclick={() => page.request(action.kind)}
              >{action.label}</Button>
            </span>
          {/each}
        </div>
        {#if hasRestart}
          <span class="note" class:risk={risky} id={noteId}>
            {#if risky}<svg class="glyph" viewBox="0 0 24 24" aria-hidden="true"><path d={icons.alert} /></svg>{/if}
            <span>{caption}</span>
          </span>
        {/if}
      </div>
    {/if}
  {/snippet}
</PageHeader>

<style>
  .header-id {
    display: flex;
    align-items: center;
    gap: var(--sp-2);
    min-width: 0;
  }

  .full-id {
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
    font-size: var(--fs-label);
    overflow-wrap: anywhere;
  }

  .action-stack {
    display: grid;
    justify-items: end;
    gap: var(--sp-2);
    min-width: 0;
  }

  .action-row {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: flex-end;
    gap: var(--sp-2);
  }

  .action {
    display: inline-flex;
    align-items: center;
    min-width: 0;
  }

  /* Under the pair of buttons it is about, right-aligned with them, on every width. */
  .note {
    display: inline-flex;
    align-items: flex-start;
    gap: var(--sp-2);
    max-width: 30rem;
    color: var(--fg-secondary);
    font-size: var(--fs-label);
    line-height: var(--lh-dense);
  }

  /* A true warning: full-strength text, the body size, a warning glyph. */
  .note.risk {
    color: var(--fg-primary);
    font-size: var(--fs-body);
    font-weight: var(--fw-label);
  }

  .glyph {
    flex: 0 0 auto;
    width: var(--icon-md);
    height: var(--icon-md);
    color: var(--sig-warn);
    fill: none;
    stroke: currentColor;
    stroke-width: 2;
    stroke-linecap: round;
    stroke-linejoin: round;
  }

  @media (max-width: 767px) {
    /* The buttons become a flush, top-aligned pair in the header's action row; the caption is the
       full-width line under them. (display: contents lets button and caption join that row directly.) */
    .action-stack,
    .action-row,
    .action {
      display: contents;
    }

    .note {
      order: 9;
      flex: 1 1 100%;
      max-width: none;
    }
  }
</style>
