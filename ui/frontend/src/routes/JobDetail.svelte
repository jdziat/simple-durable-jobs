<script lang="ts">
  import { onMount, untrack } from 'svelte'
  import Button from '../lib/components/Button.svelte'
  import ReloadButton from '../lib/components/ReloadButton.svelte'
  import ConfirmDialog from '../lib/components/ConfirmDialog.svelte'
  import PageState from '../lib/components/PageState.svelte'
  import { failureLine, JOB } from '../lib/loadError'
  import { formatTitle, jobTitle, notFoundTitle, setDocumentTitle } from '../lib/pageTitle'
    import { toast } from '../lib/stores/toast.svelte'
  import WaterfallChart from '../components/WaterfallChart.svelte'
  import JobArgsResult from './job/JobArgsResult.svelte'
  import JobCheckpoints from './job/JobCheckpoints.svelte'
  import JobError from './job/JobError.svelte'
  import JobSimilar from './job/JobSimilar.svelte'
  import JobHeader from './job/JobHeader.svelte'
  import JobRelations from './job/JobRelations.svelte'
  import JobSummary from './job/JobSummary.svelte'
  import JobTimeline from './job/JobTimeline.svelte'
  import { confirmCopy, jobHref, jobViewState } from './job/jobModel'
  import { attachJobKeys } from './job/jobKeys'
  import { createJobPage } from './job/jobPage.svelte'
  import WorkflowFailures from './workflow/WorkflowFailures.svelte'

  let { id, navigate }: { id: string; navigate: (path: string) => void } = $props()

  // The route renders; job/jobPage.svelte.ts decides, job/jobModel.ts holds the rules.
  // App keys this route on the id, so a new job is a new instance: the id is read once, on purpose.
  const page = createJobPage(untrack(() => id), (path) => navigate(path))

  let job = $derived(page.job)
  let workflow = $derived(page.workflow)
  let relations = $derived(page.relations)
  let view = $derived(jobViewState({ loading: page.loading, notFound: page.notFound, hasError: page.error !== null, hasJob: !!job }))
  let failure = $derived(page.error ? { line: failureLine(page.error, JOB), detail: page.error } : null)
  let copy = $derived(page.confirm && job ? confirmCopy(page.confirm, job) : null)
  let failedOnly = $state(false)

  // Tab title follows the load: id while loading, type + status once known, "Not found" otherwise.
  $effect(() => {
    if (job) setDocumentTitle(jobTitle(job.id, job.type, page.status))
    else if (page.notFound) setDocumentTitle(notFoundTitle())
    else if (page.error) setDocumentTitle(formatTitle("Couldn't load job"))
    else setDocumentTitle(jobTitle(id))
  })

  onMount(() => {
    const stop = page.start()
    const detach = attachJobKeys({
      back: () => page.goBack(),
      copyId: () => {
        navigator.clipboard.writeText(id).then(
          () => toast.push({ kind: 'ok', msg: 'copied job id' }),
          () => toast.push({ kind: 'err', msg: 'copy failed' }),
        )
      },
    })
    return () => {
      detach()
      stop()
    }
  })
</script>

<div class="job-detail">
  <JobHeader {page} />

  {#if view.kind === 'loading'}
    <div class="detail-layout loading-layout" role="status" aria-label="Loading job detail">
      <div class="left-pane">
        <div class="skeleton panel-skeleton"></div>
        <div class="skeleton panel-skeleton tall"></div>
      </div>
      <div class="right-pane">
        <div class="skeleton panel-skeleton wide"></div>
        <div class="skeleton panel-skeleton wide tall"></div>
      </div>
    </div>
  {:else if view.kind === 'missing'}
    <!-- Said once: the heading above, this line, and the way out. A missing id is not an alarm. -->
    <PageState icon="search" kind="missing" line="No job has this id. It may have been deleted, or the link is wrong.">
      <a class="btn-link" href={page.listHash()}>Back to jobs</a>
    </PageState>
  {:else if view.kind === 'failed' && failure}
    <PageState icon="alert" kind="failed" line={failure.line}>
      <ReloadButton onReload={() => page.reload()} />
      {#if failure.detail}
        <details class="error-details">
          <summary>Details</summary>
          <pre>{failure.detail}</pre>
        </details>
      {/if}
    </PageState>
  {:else if job}
    <!-- One order at every width: what went wrong, what else failed like it, then the lifecycle. -->
    <JobError {job} />
    <JobSimilar type={job.type} count={page.similarCount} failed={job.status === 'failed' || !!job.deadLetterReason} />
    <JobTimeline {job} />

    <div class="detail-layout">
      <div class="left-pane">
        <JobSummary {job} {relations} />
      </div>

      <div class="right-pane">
        {#if relations}<JobRelations {relations} />{/if}
        {#if page.failedInWorkflow.length > 0}
          <WorkflowFailures jobs={page.failedInWorkflow} heading="Also failed in this workflow" />
        {/if}
        <JobArgsResult {job} />
        <JobCheckpoints checkpoints={page.checkpoints} />
      </div>
    </div>

    {#if workflow}
      <section class="workflow-section panel">
        <WaterfallChart
          root={workflow.root}
          fanOuts={workflow.fanOuts}
          children={workflow.children}
          truncated={workflow.truncated}
          focusId={job.id}
          bind:failedOnly
          onJobClick={(jobId) => navigate(jobHref(jobId))}
        />
      </section>
    {/if}
  {/if}

  {#if page.confirm && copy}
    <ConfirmDialog
      title={copy.title}
      body={copy.body}
      blastRadius={copy.blastRadius || undefined}
      scope={copy.scope || undefined}
      tone={copy.tone}
      confirmWord={copy.confirmWord}
      confirmLabel={copy.confirmLabel}
      busy={page.confirmBusy}
      onConfirm={() => void page.confirmNow()}
      onCancel={page.cancelConfirm}
    >
      {#if copy.cancelFirst}
        <div class="cancel-first">
          <span>Recommended: cancel the job first, so its worker is asked to stop before anything is removed.</span>
          <Button variant="secondary" size="sm" touch onclick={() => page.switchConfirm('cancel')}>Cancel the job first</Button>
        </div>
      {/if}
    </ConfirmDialog>
  {/if}
</div>

<style>
  .job-detail {
    --label-col: 6.5rem;

    display: grid;
    /* One explicit column: a wide child scrolls inside itself instead of stretching the page. */
    grid-template-columns: minmax(0, 1fr);
    gap: var(--sp-4);
    min-width: 0;
  }

  .detail-layout {
    display: grid;
    grid-template-columns: minmax(18rem, 22.5rem) minmax(0, 1fr);
    gap: var(--sp-4);
    align-items: start;
  }

  .left-pane,
  .right-pane {
    display: grid;
    gap: var(--sp-4);
    min-width: 0;
  }

  .left-pane {
    position: sticky;
    top: var(--sp-4);
  }

  .panel {
    padding: var(--sp-4);
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    box-shadow: inset 0 1px 0 var(--inset-sheen);
  }

  .workflow-section {
    min-width: 0;
    width: 100%;
    margin-top: var(--sp-4);
  }

  .workflow-section :global(.waterfall-chart) {
    border: 0;
    background: transparent;
    box-shadow: none;
  }

  .cancel-first {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-2) var(--sp-3);
    padding: var(--sp-3);
    border: 1px solid var(--hairline-strong);
    border-radius: var(--radius-input);
    background: var(--bg-sunken);
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  .error-details {
    text-align: left;
  }

  .error-details pre {
    margin-top: var(--sp-2);
    padding: var(--sp-3);
    border: var(--border);
    border-radius: var(--radius-input);
    background: var(--bg-sunken);
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    overflow-wrap: anywhere;
    white-space: pre-wrap;
  }

  .error-details summary {
    min-height: var(--ctl-sm);
    color: var(--fg-secondary);
    cursor: pointer;
  }

  .btn-link {
    display: inline-flex;
    align-items: center;
    min-height: var(--ctl-md);
    padding: 0 var(--sp-3);
    border: 1px solid var(--input-border);
    border-radius: var(--radius-input);
    color: var(--accent-text);
    text-decoration: none;
  }

  .btn-link:focus-visible,
  .error-details summary:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  .loading-layout {
    min-height: 22.5rem;
  }

  .skeleton {
    border: var(--border);
    border-radius: var(--radius-panel);
    background:
      linear-gradient(90deg, transparent, color-mix(in srgb, var(--fg-secondary) 12%, transparent), transparent),
      var(--bg-raised);
    background-size: 220px 100%, 100% 100%;
    animation: skeletonSweep 1200ms linear infinite;
    box-shadow: inset 0 1px 0 var(--inset-sheen);
  }

  .panel-skeleton {
    height: 11.25rem;
  }

  .panel-skeleton.tall {
    height: 16.25rem;
  }

  .panel-skeleton.wide {
    height: 13.75rem;
  }

  @keyframes skeletonSweep {
    from { background-position: -220px 0, 0 0; }
    to { background-position: calc(100% + 220px) 0, 0 0; }
  }

  @media (max-width: 767px) {
    .detail-layout {
      grid-template-columns: minmax(0, 1fr);
    }

    /* Triage order on a phone: what failed, where it sits and what to do come before the
       reference facts. The two columns dissolve so every card can be placed on its own. */
    .detail-layout:not(.loading-layout),
    .detail-layout:not(.loading-layout) .left-pane,
    .detail-layout:not(.loading-layout) .right-pane {
      display: contents;
    }

    .job-detail :global(.error-box) { order: 2; }
    .job-detail :global(.similar) { order: 2; }
    .job-detail :global(.timestamps) { order: 3; }
    .job-detail :global(.relations) { order: 4; }
    .job-detail :global(.failures) { order: 5; }
    .job-detail :global(.args-box) { order: 6; }
    .job-detail :global(.result-box) { order: 7; }
    .job-detail :global(.checkpoints) { order: 8; }
    .job-detail :global(.meta) { order: 9; }
    .job-detail :global(.job-metadata) { order: 10; }
    .job-detail :global(.workflow-section) { order: 11; }

    .left-pane {
      position: static;
    }

      .error-details summary {
      min-height: var(--ctl-touch);
      display: flex;
      align-items: center;
    }

    .btn-link {
      min-height: var(--ctl-touch);
    }
  }
</style>
