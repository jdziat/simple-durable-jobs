// State and actions for the job detail route. The route and its pieces render;
// every decision lives here or in jobModel.ts. Data comes from one resource, which
// polls only while the job runs and stops for a missing or settled one.

import { jobsClient } from '../../lib/client'
import { isMissing } from '../../lib/rpcErrors'
import { backNav as sharedBackNav, type BackNav } from '../../lib/backNav'
import { createResource, type Resource } from '../../lib/stores/resource.svelte'
import { bindLive, liveEvents, liveFrozen } from '../../lib/stores/liveEvents.svelte'
import { toast } from '../../lib/stores/toast.svelte'
import { stripCode } from '../../lib/loadError'
import {
  displayStatus,
  jobActions,
  jobCrumbs,
  jobPollMs,
  mapCheckpoint,
  mapJob,
  relationsOf,
  type CheckpointItem,
  type FanOutInfo,
  type JobActionKind,
  type JobDetail,
  type WorkflowChild,
} from './jobModel'
import { isFailed } from '../workflow/workflowModel'
import type { FanOut, Job as ProtoJob } from '../../lib/gen/jobs/v1/jobs_pb'

export interface WorkflowContext {
  root: ProtoJob
  fanOuts: FanOut[]
  children: ProtoJob[]
  truncated: boolean
}

export interface JobData {
  job: JobDetail | null
  checkpoints: CheckpointItem[]
  workflow: WorkflowContext | null
  /** How many failed jobs share this job's type, or null when the count is unknown. */
  similarCount: number | null
}

export type ConfirmKind = 'cancel' | 'delete' | 'requeue'

const POLL_RUNNING_MS = 3000
const NONE: JobData = { job: null, checkpoints: [], workflow: null, similarCount: null }
/** The count is a convenience: read it once, then again only when it is this old. */
const SIMILAR_TTL_MS = 30_000

export function createJobPage(id: string, navigate: (path: string) => void, backNav: BackNav = sharedBackNav) {
  let confirm = $state<ConfirmKind | null>(null)
  let confirmBusy = $state(false)
  // The action in flight (retry/pause/resume have no dialog to hold a busy state), so a
  // double click cannot send two requests.
  let acting = $state<JobActionKind | null>(null)
  let similar: { type: string; count: number | null; at: number } | null = null

  // Workflow context is optional for a standalone job: a failure means "none".
  async function loadWorkflow(j: ProtoJob, signal: AbortSignal): Promise<WorkflowContext | null> {
    try {
      const response = await jobsClient.getWorkflow({ jobId: j.rootJobId || j.id }, { signal })
      const hasContext = response.children.length > 0 || response.fanOuts.length > 0 || !!j.parentJobId || !!j.fanOutId
      return response.root && hasContext
        ? { root: response.root, fanOuts: response.fanOuts, children: response.children, truncated: response.truncated }
        : null
    } catch {
      return null
    }
  }

  /** Failed jobs of this type, from ListJobs' total. Any failure means "unknown": the link still works. */
  async function similarFailed(type: string, signal: AbortSignal): Promise<number | null> {
    if (!type) return null
    if (similar && similar.type === type && Date.now() - similar.at < SIMILAR_TTL_MS) return similar.count
    let count: number | null = null
    try {
      const r = await jobsClient.listJobs({ status: 'failed', type, page: 1, limit: 1 }, { signal })
      count = Number(r.total)
    } catch {
      count = null
    }
    similar = { type, count, at: Date.now() }
    return count
  }

  const res: Resource<JobData> = createResource<JobData>({
    fetcher: async (signal) => {
      let response: Awaited<ReturnType<typeof jobsClient.getJob>>
      try {
        response = await jobsClient.getJob({ id }, { signal })
      } catch (e) {
        // A job that does not exist (or an id that cannot name one) is a terminal answer, not a failure to retry forever.
        if (isMissing(e)) return NONE
        throw e
      }
      if (!response.job) return NONE
      const [workflow, similarCount] = await Promise.all([loadWorkflow(response.job, signal), similarFailed(response.job.type, signal)])
      return { job: mapJob(response.job), checkpoints: response.checkpoints.map(mapCheckpoint), workflow, similarCount }
    },
    intervalMs: () => jobPollMs(res.data?.job, notFound(), liveEvents.pollIntervalMs(POLL_RUNNING_MS)),
    frozen: liveFrozen,
  })

  const job = () => res.data?.job ?? null
  const notFound = () => !!res.data && !res.data.job

  function reload() {
    return res.refresh({ restart: true, foreground: true })
  }

  /** Re-read after an action without blanking the page. */
  function afterAction() {
    return res.refresh({ restart: true })
  }

  async function call(label: string, run: () => Promise<unknown>, ok: string): Promise<boolean> {
    try {
      await run()
      toast.push({ kind: 'ok', msg: ok })
      void afterAction()
      return true
    } catch (e) {
      // Never a raw RPC code: "[unavailable] blip" becomes "Couldn't retry job: blip".
      toast.push({ kind: 'err', msg: `Couldn't ${label}${e instanceof Error && stripCode(e.message) ? `: ${stripCode(e.message)}` : ''}` })
      return false
    }
  }

  /** Where "back to the list" goes: the list with the filters the reader had. */
  function listHash() {
    return backNav.listHash()
  }

  function goBack() {
    if (backNav.cameFromList()) window.history.back()
    else navigate(listHash())
  }

  async function once(kind: JobActionKind, label: string, run: () => Promise<unknown>, ok: string) {
    if (acting) return
    acting = kind
    try {
      await call(label, run, ok)
    } finally {
      acting = null
    }
  }

  function request(kind: JobActionKind) {
    const j = job()
    if (!j) return
    if (kind === 'cancel' || kind === 'delete' || kind === 'requeue') confirm = kind
    else if (kind === 'retry') void once(kind, 'retry job', () => jobsClient.retryJob({ id }), 'job queued for retry')
    else if (kind === 'pause') void once(kind, 'pause job', () => jobsClient.pauseJob({ id }), 'job paused')
    else if (kind === 'resume') void once(kind, 'resume job', () => jobsClient.resumeJob({ id }), 'job resumed')
  }

  /** From a dialog to another one ("Cancel the job first" in the delete confirm). */
  function switchConfirm(kind: ConfirmKind) {
    if (!confirmBusy) confirm = kind
  }

  function cancelConfirm() {
    if (!confirmBusy) confirm = null
  }

  async function confirmNow() {
    const kind = confirm
    if (!kind || confirmBusy) return
    confirmBusy = true
    try {
      if (kind === 'requeue') await call('requeue job', () => jobsClient.retryJob({ id }), 'job requeued')
      else if (kind === 'cancel') await call('cancel job', () => jobsClient.cancelJob({ id }), 'job cancellation requested')
      else if (await call('delete job', () => jobsClient.deleteJob({ id }), 'job deleted')) navigate(listHash())
    } finally {
      confirmBusy = false
      confirm = null
    }
  }

  /** Subscribe to this job's live events and start polling. Returns the cleanup for onMount. */
  function start(): () => void {
    res.start()
    // This page cares about its own job; any other job's events are noise.
    const unbind = bindLive(res, (event) => event.jobId === id)
    return () => {
      unbind()
      res.dispose()
    }
  }

  return {
    get id() { return id },
    get loading() { return res.loading },
    get error() { return res.error },
    get notFound() { return notFound() },
    get job() { return job() },
    get checkpoints() { return res.data?.checkpoints ?? [] },
    get workflow() { return res.data?.workflow ?? null },
    get status() { const j = job(); return j ? displayStatus(j) : '' },
    get actions() { const j = job(); return j ? jobActions(j) : [] },
    get similarCount() { return res.data?.similarCount ?? null },
    get relations() {
      const j = job()
      const wf = res.data?.workflow ?? null
      if (!j) return null
      const asInfo = (fo: FanOut): FanOutInfo => ({
        id: fo.id, parentJobId: fo.parentJobId, status: fo.status, totalCount: fo.totalCount,
        completedCount: fo.completedCount, failedCount: fo.failedCount,
      })
      const asChild = (c: ProtoJob): WorkflowChild => ({
        id: c.id, type: c.type, status: c.status, lastError: c.lastError, deadLetteredAt: c.deadLetteredAt, fanOutId: c.fanOutId,
      })
      return relationsOf(j, wf ? { rootId: wf.root.id, fanOuts: wf.fanOuts.map(asInfo), children: wf.children.map(asChild) } : null, res.data?.similarCount ?? null)
    },
    get crumbs() {
      const j = job()
      const wf = res.data?.workflow ?? null
      const rootId = j?.rootJobId || (wf && j && wf.root.id !== j.id ? wf.root.id : '')
      return jobCrumbs({ id, listHash: listHash(), cameFromList: backNav.cameFromList(), workflowRootId: rootId, isRoot: !!j && !j.parentJobId && !j.rootJobId })
    },
    get confirm() { return confirm },
    get confirmBusy() { return confirmBusy },
    get acting() { return acting },
    /** The last refresh failed while a job is on screen: what is shown is the last good read. */
    get refreshFailed() { return !!res.data?.job && res.error !== null },
    /** Failed jobs elsewhere in this job's workflow (never this job itself). */
    get failedInWorkflow() {
      const wf = res.data?.workflow
      if (!wf) return []
      return [wf.root, ...wf.children].filter((j) => j.id !== id && isFailed(j))
    },
    get lastUpdated() { return res.lastUpdated },
    get stale() { return res.stale },
    start,
    reload,
    request,
    cancelConfirm,
    switchConfirm,
    confirmNow,
    goBack,
    listHash,
  }
}

export type JobPage = ReturnType<typeof createJobPage>
