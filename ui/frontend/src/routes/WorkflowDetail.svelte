<script lang="ts">
  import { onMount } from 'svelte'
  import { jobsClient } from '../lib/client'
  import { toast } from '../lib/stores/toast.svelte'
  import Button from '../lib/components/Button.svelte'
  import PageHeader from '../lib/components/PageHeader.svelte'
  import StatusBadge from '../lib/components/StatusBadge.svelte'
  import { formatTitle, notFoundTitle, setDocumentTitle, shortId } from '../lib/pageTitle'
  import { isNotFound } from '../lib/rpcErrors'
  import { createResource, type Resource } from '../lib/stores/resource.svelte'
  import { bindLive, isJobEvent, liveFrozen, routePollMs } from '../lib/stores/liveEvents.svelte'
  import WaterfallChart from '../components/WaterfallChart.svelte'
  import type { Job, FanOut } from '../lib/gen/jobs/v1/jobs_pb'

  let { id, navigate }: { id: string; navigate: (path: string) => void } = $props()

  // root is null when the workflow does not exist: a terminal answer, so the page
  // stops polling instead of retrying (and re-reporting) a failure forever.
  type WorkflowData = { root: Job | null; fanOuts: FanOut[]; children: Job[] }

  const workflowRes: Resource<WorkflowData> = createResource<WorkflowData>({
    fetcher: async (signal) => {
      try {
        const response = await jobsClient.getWorkflow({ jobId: id }, { signal })
        return { root: response.root ?? null, fanOuts: response.fanOuts, children: response.children }
      } catch (e) {
        if (isNotFound(e)) return { root: null, fanOuts: [], children: [] }
        throw e
      }
    },
    intervalMs: (): number => (workflowRes.data && !workflowRes.data.root ? 0 : routePollMs()),
    frozen: liveFrozen,
  })
  let root = $derived(workflowRes.data?.root ?? null)
  let fanOuts = $derived(workflowRes.data?.fanOuts ?? [])
  let children = $derived(workflowRes.data?.children ?? [])
  let loading = $derived(workflowRes.loading)
  let error = $derived(workflowRes.error ?? (workflowRes.data && !workflowRes.data.root ? 'Workflow not found' : null))
  let confirming = $state(false)
  let deleting = $state(false)

  function handleJobClick(jobId: string) {
    navigate(`#/jobs/${jobId}`)
  }

  async function deleteWorkflow() {
    // Delete the resolved true root (GetWorkflow walked up to it), not the route
    // id — deleting a mid-tree node would strand the real root + its fan-out
    // accounting. The button only renders inside {#if root}, so root is set.
    const rootId = root?.id ?? id
    deleting = true
    try {
      await jobsClient.deleteJob({ id: rootId, deleteSubtree: true })
      toast.push({ kind: 'ok', msg: 'workflow deleted' })
      navigate('#/workflows')
    } catch (e) {
      toast.push({ kind: 'err', msg: e instanceof Error ? e.message : 'Failed to delete workflow' })
      deleting = false
      confirming = false
    }
  }

  $effect(() => {
    if (root) setDocumentTitle(formatTitle(`Workflow ${shortId(id)}`, root.type, root.status))
    else if (error) setDocumentTitle(notFoundTitle())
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
    title={root ? root.type : error ? 'Workflow unavailable' : `Workflow ${shortId(id)}`}
    breadcrumbs={[{ label: 'Workflows', href: '#/workflows' }, { label: shortId(id), mono: true }]}
  >
    {#snippet after()}
      {#if root}<StatusBadge status={root.status} size="md" />{/if}
    {/snippet}
    {#snippet actions()}
      {#if root}
        {#if confirming}
          <span class="confirm-prompt">Delete this workflow and its {children.length} child job{children.length === 1 ? '' : 's'}?</span>
          <Button variant="destructive" size="sm" disabled={deleting} onclick={deleteWorkflow}>
            {deleting ? 'Deleting…' : 'Delete'}
          </Button>
          <Button variant="ghost" size="sm" disabled={deleting} onclick={() => (confirming = false)}>Cancel</Button>
        {:else}
          <Button variant="destructive" size="sm" onclick={() => (confirming = true)}>Delete workflow</Button>
        {/if}
      {/if}
    {/snippet}
  </PageHeader>

  {#if loading}
    <div class="loading">Loading...</div>
  {:else if error}
    <div class="error" role="alert">{error}</div>
  {:else if root}
    <WaterfallChart {root} {fanOuts} {children} onJobClick={handleJobClick} />
  {/if}
</div>

<style>
  .workflow-detail {
    display: grid;
    gap: var(--sp-4);
    max-width: none;
  }

  .confirm-prompt {
    color: var(--fg-secondary);
    font-size: var(--fs-small);
  }

  .loading {
    color: var(--fg-secondary);
  }

  .error {
    padding: var(--sp-3);
    border: 1px solid var(--sig-danger);
    border-radius: var(--radius-input);
    background: var(--sig-danger-bg);
    color: var(--sig-danger);
  }

  @media (max-width: 720px) {
    .workflow-detail {
      gap: var(--sp-3);
    }
  }
</style>
