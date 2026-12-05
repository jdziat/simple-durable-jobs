<script lang="ts">
  import { onMount, untrack } from 'svelte'
  import { jobsClient } from '../lib/client'
  import { toast } from '../lib/stores/toast.svelte'
  import Button from '../lib/components/Button.svelte'
  import ReloadButton from '../lib/components/ReloadButton.svelte'
  import ConfirmDialog from '../lib/components/ConfirmDialog.svelte'
  import CopyButton from '../lib/components/CopyButton.svelte'
  import PageState from '../lib/components/PageState.svelte'
  import PageHeader from '../lib/components/PageHeader.svelte'
  import StaleChip from '../lib/components/StaleChip.svelte'
  import StatusBadge from '../lib/components/StatusBadge.svelte'
  import { failureLine, friendlyError, stripCode, WORKFLOW } from '../lib/loadError'
  import { formatTitle, notFoundTitle, setDocumentTitle, shortId } from '../lib/pageTitle'
  import { isMissing } from '../lib/rpcErrors'
  import { createResource, type Resource } from '../lib/stores/resource.svelte'
  import { bindLive, isJobEvent, liveFrozen, routePollMs } from '../lib/stores/liveEvents.svelte'
  import WaterfallChart from '../components/WaterfallChart.svelte'
  import WorkflowFailures from './workflow/WorkflowFailures.svelte'
  import { jobHref, workflowHref } from './job/jobModel'
  import { deleteCopy, workflowCrumbs, workflowPollMs } from './workflow/workflowModel'
  import type { Job, FanOut } from '../lib/gen/jobs/v1/jobs_pb'

  let { id, navigate }: { id: string; navigate: (path: string) => void } = $props()

  // App keys this route on the id, so a new workflow is a new instance: the id is read once, on purpose.
  const routeId = () => untrack(() => id)

  // root is null when the workflow does not exist: a terminal answer, so the page
  // stops polling instead of retrying (and re-reporting) a failure forever.
  type WorkflowData = { root: Job | null; fanOuts: FanOut[]; children: Job[]; truncated: boolean }

  const workflowRes: Resource<WorkflowData> = createResource<WorkflowData>({
    fetcher: async (signal) => {
      try {
        const response = await jobsClient.getWorkflow({ jobId: routeId() }, { signal })
        return { root: response.root ?? null, fanOuts: response.fanOuts, children: response.children, truncated: response.truncated }
      } catch (e) {
        if (isMissing(e)) return { root: null, fanOuts: [], children: [], truncated: false }
        throw e
      }
    },
    intervalMs: (): number =>
      workflowPollMs({ hasData: !!workflowRes.data, notFound: !!workflowRes.data && !workflowRes.data.root, error: workflowRes.error }, routePollMs()),
    frozen: liveFrozen,
  })
  let root = $derived(workflowRes.data?.root ?? null)
  let fanOuts = $derived(workflowRes.data?.fanOuts ?? [])
  let children = $derived(workflowRes.data?.children ?? [])
  let truncated = $derived(workflowRes.data?.truncated ?? false)
  let notFound = $derived(!!workflowRes.data && !workflowRes.data.root)
  let failure = $derived(workflowRes.error && !workflowRes.data ? { line: failureLine(workflowRes.error, WORKFLOW), detail: friendlyError(workflowRes.error, WORKFLOW).detail } : null)
  // A poll that fails AFTER a good load keeps the last good read on screen and says so in the header
  // (the same strip as the job page); a first load that fails is the failed-load page below.
  let refreshFailed = $derived(!!workflowRes.data?.root && workflowRes.error !== null)
  let confirming = $state(false)
  let deleting = $state(false)
  let failedOnly = $state(false)
  let chartEl = $state<HTMLElement | null>(null)
  let jump = $state<{ id: string; n: number } | null>(null)

  let crumbs = $derived(workflowCrumbs(id, root?.id ?? null))
  let del = $derived(deleteCopy([...(root ? [root] : []), ...children], truncated))
  // The route id can be a child: GetWorkflow walks up to the true root, and says so here.
  let viaChild = $derived(!!root && root.id !== id)

  async function deleteWorkflow() {
    // Delete the resolved true root (GetWorkflow walked up to it), not the route
    // id — deleting a mid-tree node would strand the real root + its fan-out
    // accounting. The dialog only opens inside {#if root}, so root is set.
    const rootId = root?.id ?? id
    deleting = true
    try {
      await jobsClient.deleteJob({ id: rootId, deleteSubtree: true })
      toast.push({ kind: 'ok', msg: 'workflow deleted' })
      navigate('#/workflows')
    } catch (e) {
      toast.push({ kind: 'err', msg: `Couldn't delete workflow${e instanceof Error && stripCode(e.message) ? `: ${stripCode(e.message)}` : ''}` })
      deleting = false
      confirming = false
    }
  }

  // A failed-job link jumps to its row in the timeline: the timeline is the one place failures are filtered.
  function jumpToRow(jobId: string) {
    jump = { id: jobId, n: (jump?.n ?? 0) + 1 }
    chartEl?.scrollIntoView({ block: 'start' })
  }

  $effect(() => {
    if (root) setDocumentTitle(formatTitle(`Workflow ${shortId(id)}`, root.type, root.status))
    else if (notFound) setDocumentTitle(notFoundTitle())
    else if (failure) setDocumentTitle(formatTitle('Workflow unavailable'))
    else setDocumentTitle(formatTitle(`Workflow ${shortId(id)}`))
  })

  onMount(() => {
    workflowRes.start()
    const unbind = bindLive(workflowRes, isJobEvent)
    return () => {
      unbind()
      workflowRes.dispose()
    }
  })
</script>

<div class="workflow-detail">
  <PageHeader
    title={root ? root.type : notFound ? 'Workflow not found' : failure ? "Couldn't load this workflow" : `Workflow ${shortId(id)}`}
    breadcrumbs={crumbs}
    frozenScope="This workflow"
  >
    {#snippet after()}
      {#if root}<StatusBadge status={root.status} size="md" />{/if}
    {/snippet}
    {#snippet status()}
      {#if refreshFailed}
        <StaleChip testid="workflow-stale" since={workflowRes.lastUpdated} onReload={() => workflowRes.refresh({ restart: true })} />
      {/if}
    {/snippet}
    {#snippet meta()}
      {#if root}
        <div class="root-line">
          <span class="root-id">{root.id}</span>
          <CopyButton text={root.id} label="Copy root job id" touch />
        </div>
        {#if viaChild}
          <p class="via">Opened from {shortId(id)}, a job inside this workflow.
            <a href={jobHref(id)}>Open that job</a></p>
        {/if}
      {/if}
    {/snippet}
    {#snippet actions()}
      {#if root}
        <a class="root-link" href={jobHref(root.id)}>Open root job</a>
        <Button variant="destructive" size="sm" touch onclick={() => (confirming = true)}>Delete workflow</Button>
      {/if}
    {/snippet}
  </PageHeader>

  <!-- A reload of the failed page keeps the failed page (its Reload button says "Reloading…"); the skeleton is for a first load. -->
  {#if workflowRes.loading && !failure}
    <div class="skeleton chart-skeleton" role="status" aria-label="Loading workflow"></div>
  {:else if notFound}
    <PageState icon="search" kind="missing" line="No workflow has this id. It may have been deleted, or the link is wrong.">
      <a class="btn-link" href="#/workflows">Back to workflows</a>
    </PageState>
  {:else if failure}
    <PageState icon="alert" kind="failed" line={failure.line}>
      <ReloadButton onReload={() => workflowRes.refresh({ restart: true, foreground: true })} />
      {#if failure.detail}
        <details class="error-details"><summary>Details</summary><pre>{failure.detail}</pre></details>
      {/if}
    </PageState>
  {:else if root}
    <WorkflowFailures jobs={[root, ...children]} onJump={jumpToRow} />
    <div bind:this={chartEl}>
      <WaterfallChart {root} {fanOuts} {children} {truncated} focusId={viaChild ? id : ''} jumpTo={jump} bind:failedOnly onJobClick={(jobId) => navigate(jobHref(jobId))} />
    </div>
  {/if}

  {#if confirming && root}
    <ConfirmDialog
      title={del.title}
      body={del.body}
      blastRadius={del.blastRadius}
      confirmWord="DELETE"
      confirmLabel="Delete"
      busy={deleting}
      onConfirm={() => void deleteWorkflow()}
      onCancel={() => { if (!deleting) confirming = false }}
    />
  {/if}
</div>

<style>
  .workflow-detail {
    display: grid;
    /* One explicit column: a wide child (a table, the timeline) scrolls inside itself instead of stretching the page. */
    grid-template-columns: minmax(0, 1fr);
    gap: var(--sp-4);
    max-width: none;
    min-width: 0;
  }

  .root-line {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--sp-2) var(--sp-3);
    min-width: 0;
  }

  .root-id {
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
    font-size: var(--fs-label);
    overflow-wrap: anywhere;
  }

  .root-link,
  .via a {
    color: var(--accent-text);
    text-decoration: none;
  }

  .root-link {
    display: inline-flex;
    align-items: center;
    min-height: var(--ctl-sm);
    padding: 0 var(--sp-3);
    border: 1px solid var(--input-border);
    border-radius: var(--radius-input);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
  }

  .root-link:hover,
  .via a:hover {
    text-decoration: underline;
  }

  .via {
    color: var(--fg-secondary);
    font-size: var(--fs-label);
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
  .root-link:focus-visible,
  .via a:focus-visible,
  .error-details summary:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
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

  .chart-skeleton {
    height: 22.5rem;
  }

  @keyframes skeletonSweep {
    from { background-position: -220px 0, 0 0; }
    to { background-position: calc(100% + 220px) 0, 0 0; }
  }

  @media (max-width: 767px) {
    .workflow-detail {
      gap: var(--sp-3);
    }

      .root-line {
      gap: var(--sp-1) var(--sp-3);
    }

    .root-link,
    .via a,
    .btn-link {
      display: inline-flex;
      align-items: center;
      min-height: var(--ctl-touch);
    }

    /* One id line: it truncates rather than wrapping under the controls. */
    .root-id {
      min-width: 0;
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }

    .root-line {
      flex-wrap: nowrap;
    }

    .error-details summary {
      display: flex;
      align-items: center;
      min-height: var(--ctl-touch);
    }
  }
</style>
