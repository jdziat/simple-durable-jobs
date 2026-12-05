// Workflow detail: the rules that do not need the DOM.

import { headline } from '../../lib/payload'
import { shortId } from '../../lib/pageTitle'

export interface WorkflowJob {
  id: string
  type: string
  status: string
  lastError?: string
  deadLetteredAt?: object | null
}

export const MAX_FAILED_ROWS = 8
const ACTIVE = new Set(['running', 'waiting', 'retrying', 'paused'])

/**
 * ms between re-reads; 0 means "do not poll". A workflow that does not exist is a
 * terminal answer, and a first load that failed waits for Try again instead of
 * retrying in a loop. Once there is data, a failed poll keeps polling (the last good
 * data stays on screen and the ticker says it is stale).
 */
export function workflowPollMs(state: { hasData: boolean; notFound: boolean; error: string | null }, basePollMs: number): number {
  if (state.notFound) return 0
  if (!state.hasData && state.error) return 0
  return basePollMs
}

export function isFailed(job: Pick<WorkflowJob, 'status' | 'deadLetteredAt'>): boolean {
  return job.status === 'failed' || !!job.deadLetteredAt
}

export interface FailedRow {
  id: string
  type: string
  short: string
  /** First line of the error, bounded. */
  reason: string
  deadLettered: boolean
}

export function failedRows(jobs: readonly WorkflowJob[], max = MAX_FAILED_ROWS): { rows: FailedRow[]; more: number } {
  const failed = jobs.filter(isFailed)
  return {
    rows: failed.slice(0, max).map((j) => ({
      id: j.id,
      type: j.type || 'job',
      short: shortId(j.id),
      reason: headline(j.lastError ?? '', 140),
      deadLettered: !!j.deadLetteredAt,
    })),
    more: Math.max(0, failed.length - max),
  }
}

export interface Crumb {
  label: string
  href?: string
  mono?: boolean
}

/** Workflows / <root> : when the route id is a child, the crumb names the true root and the child is the trail's end. */
export function workflowCrumbs(routeId: string, rootId: string | null): Crumb[] {
  const crumbs: Crumb[] = [{ label: 'Workflows', href: '#/workflows' }]
  if (rootId && rootId !== routeId) {
    crumbs.push({ label: `Workflow ${shortId(rootId)}`, href: `#/workflows/${encodeURIComponent(rootId)}`, mono: true })
  }
  crumbs.push({ label: shortId(routeId), mono: true })
  return crumbs
}

/**
 * What the workflow delete says. The client only knows the jobs it was given: the server caps the
 * tree it returns (maxWorkflowJobs), and a subtree delete removes everything under the root, cap or
 * not. When the tree is cut short the count is a floor ("at least N"), never a total.
 */
export function deleteCopy(jobs: readonly Pick<WorkflowJob, 'status'>[], truncated = false): { title: string; body: string; blastRadius: string } {
  const children = Math.max(0, jobs.length - 1)
  const live = jobs.filter((j) => ACTIVE.has(j.status)).length
  const noun = `${truncated ? 'at least ' : ''}${children} child job${children === 1 ? '' : 's'}`
  const cut = truncated ? ' (the list is cut short)' : ''
  return {
    title: 'Delete workflow',
    body: `Delete this workflow and its ${noun}${cut}?${live > 0 ? ` ${live} ${live === 1 ? 'job is' : 'jobs are'} running, waiting or paused${truncated ? ' in the part shown' : ''}: the server deletes by id and does not check status, so a worker may still be mid-run.` : ''}`,
    blastRadius: `Permanently deletes the root job, ${noun}${cut} and all their saved checkpoints.${truncated ? ' Jobs beyond the ones listed are deleted too.' : ''} This cannot be undone.`,
  }
}
