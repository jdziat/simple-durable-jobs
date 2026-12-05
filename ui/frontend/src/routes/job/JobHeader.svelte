<script lang="ts">
  import Button from '../../lib/components/Button.svelte'
  import CopyButton from '../../lib/components/CopyButton.svelte'
  import PageHeader, { type Crumb } from '../../lib/components/PageHeader.svelte'
  import StatusBadge from '../../lib/components/StatusBadge.svelte'
  import { isPlainClick } from '../../lib/backNav'
  import { shortId } from '../../lib/pageTitle'
  import { absolute } from '../../lib/time'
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
      <span class="stale-chip" role="status" data-testid="job-stale">
        <strong>Stale</strong>
        <span class="when">last good read {absolute(new Date(page.lastUpdated))}</span>
        <button type="button" class="stale-retry" onclick={() => void page.reload()}>Reload</button>
      </span>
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
          <!-- Right beside the button it is about: what the restart will really do to THIS job. -->
          {#if action.kind === 'retry' || action.kind === 'requeue'}
            <span class="note" class:risk={risky} id={noteId}>
              {#if risky}<svg class="glyph" viewBox="0 0 24 24" aria-hidden="true"><path d={icons.alert} /></svg>{/if}
              <span>{caption}</span>
            </span>
          {/if}
        </span>
      {/each}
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

  .action {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-3);
    min-width: 0;
  }

  /* Beside the button it is about, in the same row, never wrapped away from it on a desktop. */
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

  .stale-chip {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-3);
    min-width: 0;
    height: var(--sp-12);
    padding: 0 0 0 var(--sp-4);
    border: 2px solid var(--sig-warn);
    border-radius: var(--radius-input);
    background: color-mix(in srgb, var(--sig-warn) 12%, var(--bg-base));
    color: var(--fg-primary);
    font-size: var(--fs-label);
    white-space: nowrap;
  }

  .stale-chip .when {
    overflow: hidden;
    color: var(--fg-secondary);
    text-overflow: ellipsis;
  }

  .stale-retry {
    align-self: stretch;
    min-height: var(--ctl-touch);
    padding: 0 var(--sp-4);
    border: 0;
    border-left: var(--border-strong);
    background: var(--bg-raised);
    color: var(--fg-primary);
    font: inherit;
    font-weight: var(--fw-label);
    cursor: pointer;
  }

  .stale-retry:hover {
    background: var(--bg-sunken);
  }

  .stale-retry:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: -2px;
  }

  @media (max-width: 767px) {
    .stale-chip .when {
      display: none;
    }

    /* The buttons become a flush, top-aligned pair in the header's action row; the caption is the
       full-width line under them. (display: contents lets button and caption join that row directly.) */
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
