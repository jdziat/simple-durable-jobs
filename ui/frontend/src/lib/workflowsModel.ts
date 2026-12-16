// Workflows list rules that do not need the DOM. Pure.
//
// What the server can and cannot say (ui/service.go ListWorkflows): the status filter matches the ROOT
// job's status, the counts come from fan-out counters, and "running" is total - completed - failed -
// cancelled (running AND pending children together). Sorting and "failed first" can only reorder the
// page that was loaded; they do not look at other pages.

import { segmentsOf, type Segments } from './workflowProgress'

export const PAGE_SIZE = 20

/** The filter row. The empty value is "All". These are root-job statuses (what the server filters on). */
export const STATUS_FILTERS: { value: string; label: string }[] = [
  { value: '', label: 'All' },
  { value: 'failed', label: 'Failed' },
  { value: 'running', label: 'Running' },
  { value: 'completed', label: 'Completed' },
]

/** Every status the server accepts, so an older link such as ?status=paused still filters. */
const KNOWN_STATUS = ['pending', 'running', 'completed', 'failed', 'cancelled', 'paused', 'waiting', 'retrying']

export type WorkflowSort = 'newest' | 'failed' | 'failures' | 'progress'

export const SORT_OPTIONS: { value: WorkflowSort; label: string }[] = [
  { value: 'failed', label: 'Failed first' },
  { value: 'newest', label: 'Newest first' },
  { value: 'failures', label: 'Most failed jobs' },
  { value: 'progress', label: 'Most progress' },
]

export interface WorkflowsView {
  status: string
  q: string
  sort: WorkflowSort
  page: number
}

/** Failed first is the default: the list opens on what needs a look. */
export const DEFAULT_VIEW: WorkflowsView = { status: '', q: '', sort: 'failed', page: 1 }

export function parseWorkflowsQuery(input: string): WorkflowsView {
  const view = { ...DEFAULT_VIEW }
  try {
    const text = String(input ?? '')
    const at = text.indexOf('?')
    const params = new URLSearchParams(at >= 0 ? text.slice(at + 1) : '')
    const status = params.get('status') ?? ''
    view.status = KNOWN_STATUS.includes(status) ? status : ''
    // `search` is what older links used.
    view.q = (params.get('q') ?? params.get('search') ?? '').slice(0, 256)
    const sort = params.get('sort')
    if (sort === 'newest' || sort === 'failed' || sort === 'failures' || sort === 'progress') view.sort = sort
    // `age` is the old name for newest first.
    else if (sort === 'age') view.sort = 'newest'
    const page = Number.parseInt(params.get('page') ?? '', 10)
    view.page = Number.isFinite(page) && page >= 1 ? Math.min(page, 100_000) : 1
  } catch {
    return { ...DEFAULT_VIEW }
  }
  return view
}

export function workflowsHash(view: WorkflowsView): string {
  const params = new URLSearchParams()
  if (view.status) params.set('status', view.status)
  if (view.q) params.set('q', view.q)
  if (view.sort !== DEFAULT_VIEW.sort) params.set('sort', view.sort)
  if (view.page > 1) params.set('page', String(view.page))
  const query = params.toString()
  return query ? `#/workflows?${query}` : '#/workflows'
}

/** The filter row's options: the four filters, plus the current status when a link carries another one. */
export function filterOptions(status: string): { value: string; label: string }[] {
  if (STATUS_FILTERS.some((f) => f.value === status)) return STATUS_FILTERS
  return [...STATUS_FILTERS, { value: status, label: status.charAt(0).toUpperCase() + status.slice(1) }]
}

type Stamp = { toDate?: () => Date }

export interface ProtoWorkflow {
  rootJob?: { id: string; type: string; status: string; createdAt?: Stamp; lastError?: string }
  totalJobs: number
  completedJobs: number
  failedJobs: number
  runningJobs: number
  strategy: string
}

export interface WorkflowRow {
  rootId: string
  rootType: string
  rootStatus: string
  strategy: string
  seg: Segments
  createdAt: Date | null
  /** Anything failed: failed children, or a root that itself failed. */
  failing: boolean
}

export function toWorkflowRow(wf: ProtoWorkflow): WorkflowRow {
  // Clamped in one place (workflowProgress.ts) so the segments can never overflow the track.
  const seg = segmentsOf({ total: wf.totalJobs, completed: wf.completedJobs, failed: wf.failedJobs, running: wf.runningJobs })
  const created = wf.rootJob?.createdAt?.toDate?.()
  const rootStatus = wf.rootJob?.status ?? ''
  return {
    rootId: wf.rootJob?.id ?? '',
    rootType: wf.rootJob?.type ?? '',
    rootStatus,
    strategy: wf.strategy,
    seg,
    createdAt: created && !Number.isNaN(created.getTime()) ? created : null,
    failing: seg.failed > 0 || rootStatus === 'failed',
  }
}

export function matches(row: WorkflowRow, q: string): boolean {
  const needle = q.trim().toLowerCase()
  if (!needle) return true
  return row.rootId.toLowerCase().includes(needle) || row.rootType.toLowerCase().includes(needle) || row.strategy.toLowerCase().includes(needle)
}

function newestFirst(a: WorkflowRow, b: WorkflowRow): number {
  return (b.createdAt?.getTime() ?? 0) - (a.createdAt?.getTime() ?? 0)
}

function progress(row: WorkflowRow): number {
  return row.seg.total === 0 ? 0 : row.seg.completed / row.seg.total
}

/** Reorders (and filters by search) the rows of ONE page; the server's page boundaries are not touched. */
export function arrangeWorkflows(rows: readonly WorkflowRow[], view: Pick<WorkflowsView, 'q' | 'sort'>): WorkflowRow[] {
  return rows.filter((r) => matches(r, view.q)).sort((a, b) => {
    switch (view.sort) {
      case 'failed': return Number(b.failing) - Number(a.failing) || b.seg.failed - a.seg.failed || newestFirst(a, b)
      case 'failures': return b.seg.failed - a.seg.failed || newestFirst(a, b)
      case 'progress': return progress(b) - progress(a) || newestFirst(a, b)
      default: return newestFirst(a, b)
    }
  })
}

/**
 * Where "Open failed job" goes. The list does not carry child ids, so the page asks GetWorkflow when
 * the control is used. The first failed child wins; a root that failed with no failed child opens
 * the root; if neither is found (the roll-up counters moved on) it opens the workflow itself.
 */
export function failedTarget(
  rootId: string,
  rootStatus: string,
  children: readonly { id: string; status: string; deadLetteredAt?: unknown }[],
): string {
  const child = children.find((j) => j.id !== rootId && (j.status === 'failed' || !!j.deadLetteredAt))
  if (child) return `#/jobs/${encodeURIComponent(child.id)}`
  if (rootStatus === 'failed') return `#/jobs/${encodeURIComponent(rootId)}`
  return `#/workflows/${encodeURIComponent(rootId)}`
}

export function pageCount(total: number, size = PAGE_SIZE): number {
  return Math.max(1, Math.ceil(total / size))
}

export function rangeOf(total: number, page: number, size = PAGE_SIZE): { start: number; end: number } {
  return { start: total === 0 ? 0 : Math.min((page - 1) * size + 1, total), end: Math.min(page * size, total) }
}
