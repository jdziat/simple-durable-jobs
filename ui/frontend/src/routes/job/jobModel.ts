// Job detail: the data model and every rule that does not need the DOM. The route
// and its pieces render; this file decides (what the job is, which actions apply,
// what it links to, when to poll, what a confirm says).

import { isActiveStatus } from '../../lib/jobsBulk'
import { emptyFilter, jobsHash } from '../../lib/jobsQuery'
import { shortId } from '../../lib/pageTitle'

type TimeValue = Date | null
type ProtoTime = { toDate?: () => Date } | null | undefined

export interface JobDetail {
  id: string
  type: string
  queue: string
  tenant: string
  metadata: Record<string, string>
  status: string
  priority: number
  attempt: number
  maxRetries: number
  worker: string
  args: Uint8Array
  result: Uint8Array
  lastError: string
  parentJobId: string
  rootJobId: string
  fanOutId: string
  fanOutIndex: number
  createdAt: TimeValue
  startedAt: TimeValue
  completedAt: TimeValue
  deadLetteredAt: TimeValue
  deadLetterReason: string
}

export interface CheckpointItem {
  id: string
  callIndex: number
  callType: string
  result: Uint8Array
  error: string
  createdAt: TimeValue
}

export function toDate(value: ProtoTime): TimeValue {
  if (!value?.toDate) return null
  const date = value.toDate()
  return Number.isNaN(date.getTime()) ? null : date
}

type ProtoJobLike = {
  id: string; type: string; queue: string; tenant?: string; metadata?: Record<string, string>; status: string
  priority: number; attempt: number; maxRetries: number; worker?: string; args?: Uint8Array; result?: Uint8Array
  lastError?: string; parentJobId?: string; rootJobId?: string; fanOutId?: string; fanOutIndex?: number
  createdAt?: ProtoTime; startedAt?: ProtoTime; completedAt?: ProtoTime; deadLetteredAt?: ProtoTime; deadLetterReason?: string
}

export function mapJob(j: ProtoJobLike): JobDetail {
  return {
    id: j.id,
    type: j.type,
    queue: j.queue,
    tenant: j.tenant ?? '',
    metadata: { ...(j.metadata ?? {}) },
    status: j.status,
    priority: j.priority,
    attempt: j.attempt,
    maxRetries: j.maxRetries,
    worker: j.worker ?? '',
    args: j.args ?? new Uint8Array(),
    result: j.result ?? new Uint8Array(),
    lastError: j.lastError ?? '',
    parentJobId: j.parentJobId ?? '',
    rootJobId: j.rootJobId ?? '',
    fanOutId: j.fanOutId ?? '',
    fanOutIndex: j.fanOutIndex ?? 0,
    createdAt: toDate(j.createdAt),
    startedAt: toDate(j.startedAt),
    completedAt: toDate(j.completedAt),
    deadLetteredAt: toDate(j.deadLetteredAt),
    deadLetterReason: j.deadLetterReason ?? '',
  }
}

export function mapCheckpoint(cp: { id: string; callIndex: number; callType: string; result: Uint8Array; error: string; createdAt?: ProtoTime }): CheckpointItem {
  return { id: cp.id, callIndex: cp.callIndex, callType: cp.callType, result: cp.result, error: cp.error, createdAt: toDate(cp.createdAt) }
}

/** The status the reader sees: a dead-lettered job is a failed job with dead_lettered_at set. */
export function displayStatus(job: Pick<JobDetail, 'status' | 'deadLetteredAt'>): string {
  return job.deadLetteredAt ? 'dead-lettered' : job.status
}

export function isRunning(job: Pick<JobDetail, 'status' | 'deadLetteredAt'> | null | undefined): boolean {
  return !!job && job.status === 'running' && !job.deadLetteredAt
}

// ---- polling ---------------------------------------------------------------

/**
 * How often to re-read the job, in ms; 0 means "do not poll".
 *
 * Only a running job changes by itself. A job that does not exist is a terminal
 * answer, and a settled job changes only when something acts on it, which the live
 * stream (or the refresh after an action) covers. A failure before any data arrived
 * is not retried in a loop either: the error state has a Try again button.
 */
export function jobPollMs(job: JobDetail | null | undefined, notFound: boolean, basePollMs: number): number {
  if (notFound || !job) return 0
  return isRunning(job) ? basePollMs : 0
}

// ---- actions ---------------------------------------------------------------

export type JobActionKind = 'retry' | 'requeue' | 'pause' | 'resume' | 'cancel' | 'delete'

export interface JobActionSpec {
  kind: JobActionKind
  label: string
  /** Retry and Requeue are the primary action of a failed job; Delete and Cancel are the quiet red ones. */
  variant: 'primary' | 'secondary' | 'destructive'
  /** Class the existing e2e selectors know (.btn-retry, .btn-requeue, ...). */
  className: string
  /** True when the action opens a typed-word confirm first. */
  confirms: boolean
  /** Tooltip: the consequence in one sentence. */
  hint: string
}

const HINTS: Record<JobActionKind, string> = {
  retry: 'Restarts the job from the beginning: its saved checkpoints are cleared, so every step runs again.',
  requeue: 'Clears the dead-letter state and replays the job from scratch: saved checkpoints are deleted.',
  pause: 'Stops the job from being picked up until it is resumed.',
  resume: 'Lets the job be picked up again.',
  cancel: 'Asks the running handler to stop by cancelling its context.',
  delete: 'Deletes the job and its saved checkpoints permanently.',
}

const LABELS: Record<JobActionKind, string> = {
  retry: 'Retry', requeue: 'Requeue', pause: 'Pause', resume: 'Resume', cancel: 'Cancel', delete: 'Delete',
}

/** The real risk of a restart, in the words the Requeue confirm and the caption beside the button share. */
export const RESTART_RISK = 'Saved checkpoints are cleared, so steps with side effects (charges, emails) run again.'

/**
 * The sentence beside Retry/Requeue. It says only what is true for THIS job: a job that never started
 * (or has no checkpoints) has nothing to clear, so the warning would be false.
 */
export function restartRisk(job: Pick<JobDetail, 'startedAt'>, checkpointCount: number): boolean {
  return !!job.startedAt && checkpointCount > 0
}

export function restartCaption(job: Pick<JobDetail, 'startedAt'>, checkpointCount: number): string {
  return restartRisk(job, checkpointCount) ? `Restarts from the beginning. ${RESTART_RISK}` : 'Restarts the job.'
}

/** The one action bar: what this job can be asked to do, in the order they appear. */
export function jobActions(job: Pick<JobDetail, 'status' | 'deadLetteredAt'>): JobActionSpec[] {
  const kinds: JobActionKind[] = []
  if (job.deadLetteredAt) kinds.push('requeue')
  else if (job.status === 'failed') kinds.push('retry')
  if (!job.deadLetteredAt) {
    if (job.status === 'pending' || job.status === 'running') kinds.push('pause')
    if (job.status === 'paused') kinds.push('resume')
    if (job.status === 'running') kinds.push('cancel')
  }
  kinds.push('delete')
  return kinds.map((kind) => ({
    kind,
    label: LABELS[kind],
    variant: kind === 'cancel' || kind === 'delete' ? 'destructive' : kind === 'retry' || kind === 'requeue' ? 'primary' : 'secondary',
    className: `btn-${kind}`,
    confirms: kind === 'requeue' || kind === 'cancel' || kind === 'delete',
    hint: HINTS[kind],
  }))
}

export interface ConfirmCopy {
  title: string
  body: string
  /** The red scope box: only for acts that destroy something. Requeue and cancel do not use it. */
  blastRadius: string
  /** A neutral one-line scope for acts that are not destructive. */
  scope: string
  confirmWord: string
  confirmLabel: string
  /** 'danger' = red confirm; 'neutral' = the normal primary button. */
  tone: 'danger' | 'neutral'
  /** Offer "Cancel the job first" as the recommended path. */
  cancelFirst: boolean
}

/** What each confirm says. The server's DeleteJob does not check status, so a live job's delete warns. */
export function confirmCopy(kind: 'cancel' | 'delete' | 'requeue', job: Pick<JobDetail, 'id' | 'status'>): ConfirmCopy {
  if (kind === 'cancel') {
    return {
      title: 'Cancel running job',
      body: 'Cancel this running job? This interrupts the handler cooperatively by cancelling its context; handlers that ignore context are not force-killed.',
      blastRadius: `Requests cooperative cancellation for ${job.id}. The handler may continue if it ignores context cancellation.`,
      scope: '',
      confirmWord: 'CANCEL',
      confirmLabel: 'Cancel job',
      tone: 'danger',
      cancelFirst: false,
    }
  }
  if (kind === 'requeue') {
    // Not destructive: the job is replayed, nothing is lost that a replay does not redo. No red box.
    return {
      title: 'Requeue dead-lettered job',
      body: `This replays the job FROM SCRATCH, including steps that already succeeded. ${RESTART_RISK} Safe only if the handler is idempotent.`,
      blastRadius: '',
      scope: `Requeues ${job.id} and clears its dead-letter state.`,
      confirmWord: 'REQUEUE',
      confirmLabel: 'Requeue',
      tone: 'neutral',
      cancelFirst: false,
    }
  }
  const live = isActiveStatus(job.status)
  return {
    title: 'Delete job',
    body: live
      ? `Delete this ${job.status} job permanently? The server deletes by id and does not check status: its worker may still be mid-run.`
      : 'Delete this job permanently?',
    blastRadius: `Permanently deletes job ${job.id}. This cannot be undone.`,
    scope: '',
    confirmWord: 'DELETE',
    confirmLabel: 'Delete job',
    tone: 'danger',
    // Cancelling asks the worker to stop first; deleting a running job leaves it running unseen.
    cancelFirst: job.status === 'running',
  }
}

// ---- relations -------------------------------------------------------------

export interface FanOutInfo {
  id: string
  parentJobId: string
  status: string
  totalCount: number
  completedCount: number
  failedCount: number
}

export interface WorkflowChild {
  id: string
  type: string
  status: string
  lastError?: string
  /** Present when dead-lettered (a proto timestamp or a Date); only its presence is read. */
  deadLetteredAt?: object | null
  fanOutId?: string
}

export interface JobLink {
  label: string
  href: string
  /** The id the link points at, shown in mono. */
  id?: string
}

export interface Relations {
  parent: JobLink | null
  root: JobLink | null
  /** The workflow this job belongs to (its root), or null for a standalone job. */
  workflow: JobLink | null
  /** "Child 2 of 5 in this fan-out" for a fan-out child. */
  fanOutChild: string
  /** This job's own fan-outs. */
  ownFanOuts: { fanOut: FanOutInfo; label: string }[]
  /** The queue as a link into the list (the Metadata card shows it; it is not repeated in Related). */
  queue: JobLink | null
  /** Failed jobs of this type, with the count when it is known. */
  similarFailed: (JobLink & { count: number | null }) | null
}

export function jobHref(id: string): string {
  return `#/jobs/${encodeURIComponent(id)}`
}

export function workflowHref(id: string): string {
  return `#/workflows/${encodeURIComponent(id)}`
}

export function queueHref(queue: string): string {
  return jobsHash({ ...emptyFilter(), queue, all: true })
}

export function similarFailedHref(type: string): string {
  return jobsHash({ ...emptyFilter(), status: 'attention', type })
}

export function similarLabel(type: string, count: number | null): string {
  return count === null ? `Failed ${type} jobs` : `Failed ${type} jobs (${count.toLocaleString()})`
}

/**
 * The "same type" pivot under the Last Error card. A count of zero is not a destination: a link to an empty
 * list is a dead end, so it is plain words ("No other failed X jobs"). The count includes this job when it is
 * itself failed, so "1" on a failed job also means no other. An unknown count (never loaded) still links.
 */
export function similarView(
  type: string,
  count: number | null,
  thisJobFailed: boolean,
): { kind: 'link'; label: string; href: string } | { kind: 'none'; text: string } | null {
  if (!type) return null
  const others = count === null ? null : Math.max(0, count - (thisJobFailed ? 1 : 0))
  if (others === 0) return { kind: 'none', text: `No other failed ${type} jobs` }
  return { kind: 'link', label: similarLabel(type, count), href: similarFailedHref(type) }
}

export function isFailedChild(job: Pick<WorkflowChild, 'status' | 'deadLetteredAt'>): boolean {
  return job.status === 'failed' || !!job.deadLetteredAt
}

export function relationsOf(
  job: Pick<JobDetail, 'id' | 'type' | 'queue' | 'parentJobId' | 'rootJobId' | 'fanOutId' | 'fanOutIndex'>,
  workflow: { rootId: string; fanOuts: FanOutInfo[]; children: WorkflowChild[] } | null,
  similarCount: number | null = null,
): Relations {
  const rootId = job.rootJobId || (workflow && workflow.rootId !== job.id ? workflow.rootId : '')
  const parent = job.parentJobId ? { label: 'Parent job', href: jobHref(job.parentJobId), id: job.parentJobId } : null
  const root = rootId && rootId !== job.parentJobId ? { label: 'Root job', href: jobHref(rootId), id: rootId } : null
  const wfRoot = rootId || (workflow ? job.id : '')
  const ownFanOuts = (workflow?.fanOuts ?? [])
    .filter((fo) => fo.parentJobId === job.id)
    .map((fanOut) => ({
      fanOut,
      label: `${fanOut.completedCount}/${fanOut.totalCount} completed${fanOut.failedCount > 0 ? `, ${fanOut.failedCount} failed` : ''}`,
    }))
  const fanOutInfo = job.fanOutId ? workflow?.fanOuts.find((f) => f.id === job.fanOutId) : undefined
  return {
    parent,
    root,
    workflow: wfRoot && workflow ? { label: 'Open workflow', href: workflowHref(wfRoot), id: wfRoot } : null,
    fanOutChild: job.fanOutId ? `Child ${job.fanOutIndex + 1}${fanOutInfo ? ` of ${fanOutInfo.totalCount}` : ''} in its fan-out` : '',
    ownFanOuts,
    queue: job.queue ? { label: job.queue, href: queueHref(job.queue) } : null,
    similarFailed: job.type ? { label: similarLabel(job.type, similarCount), href: similarFailedHref(job.type), count: similarCount } : null,
  }
}

// ---- breadcrumbs -----------------------------------------------------------

export interface CrumbSpec {
  label: string
  href?: string
  mono?: boolean
  /** Return to the list through history (keeps its scroll and filters) instead of following the link. */
  back?: boolean
}

export function jobCrumbs(opts: { id: string; listHash: string; cameFromList: boolean; workflowRootId?: string; isRoot?: boolean }): CrumbSpec[] {
  const crumbs: CrumbSpec[] = [{ label: 'Jobs', href: opts.listHash, back: opts.cameFromList }]
  if (opts.workflowRootId && !opts.isRoot) {
    crumbs.push({ label: `Workflow ${shortId(opts.workflowRootId)}`, href: workflowHref(opts.workflowRootId), mono: true })
  }
  crumbs.push({ label: shortId(opts.id), mono: true })
  return crumbs
}

// ---- what the page shows --------------------------------------------------

export type JobViewKind = 'loading' | 'missing' | 'failed' | 'ready'

/**
 * Which page to render. A job on screen always wins over an error: one failed poll must not replace a
 * good page (it is shown, flagged `stale`). Only a failure with nothing to show is the failed page.
 */
export function jobViewState(i: { loading: boolean; notFound: boolean; hasError: boolean; hasJob: boolean }): { kind: JobViewKind; stale: boolean } {
  // A reload of the failed page keeps the failed page (its Reload button says "Reloading…"); the skeleton is for
  // a first load, when there is nothing yet to be failed about.
  if (i.loading && !(i.hasError && !i.hasJob && !i.notFound)) return { kind: 'loading', stale: false }
  if (i.notFound) return { kind: 'missing', stale: false }
  if (i.hasJob) return { kind: 'ready', stale: i.hasError }
  if (i.hasError) return { kind: 'failed', stale: false }
  return { kind: 'loading', stale: false }
}

/**
 * The dead-letter reason without what the error card above already says. The server writes
 * "max retries exhausted: <last error>"; the strip keeps only "max retries exhausted".
 */
export function uniqueReason(reason: string, lastError: string): string {
  const r = reason.trim()
  const e = lastError.trim()
  if (!r) return ''
  if (!e) return r
  if (r === e) return ''
  const at = r.indexOf(e)
  if (at === -1) return r
  const rest = `${r.slice(0, at)} ${r.slice(at + e.length)}`.replace(/\s+/g, ' ').trim().replace(/[:;,\-\u2013\u2014\s]+$/, '').replace(/^[:;,\-\u2013\u2014\s]+/, '')
  return rest
}
