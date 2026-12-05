import { describe, expect, test } from 'vitest'
import {
  arrangeWorkflows,
  failedTarget,
  filterOptions,
  matches,
  pageCount,
  parseWorkflowsQuery,
  rangeOf,
  STATUS_FILTERS,
  toWorkflowRow,
  workflowsHash,
  type WorkflowRow,
} from './workflowsModel'
import { segmentsOf } from './workflowProgress'

function row(over: Partial<WorkflowRow> & { total?: number; completed?: number; failed?: number; running?: number } = {}): WorkflowRow {
  const { total = 10, completed = 0, failed = 0, running = 0, ...rest } = over
  const seg = segmentsOf({ total, completed, failed, running })
  return { rootId: 'r1', rootType: 'BatchProcess', rootStatus: 'running', strategy: 'collect', seg, createdAt: new Date(1_000), failing: failed > 0, ...rest }
}

describe('toWorkflowRow', () => {
  test('uses the clamped segments and the root job', () => {
    const r = toWorkflowRow({
      rootJob: { id: 'abc', type: 'Batch', status: 'running', createdAt: { toDate: () => new Date(5000) } },
      totalJobs: 4, completedJobs: 3, failedJobs: 3, runningJobs: 0, strategy: 'collect',
    })
    expect(r.seg).toMatchObject({ total: 4, completed: 3, failed: 1, clamped: true })
    expect(r).toMatchObject({ rootId: 'abc', rootType: 'Batch', rootStatus: 'running', strategy: 'collect', failing: true })
    expect(r.createdAt?.getTime()).toBe(5000)
  })

  test('failing is a failed child OR a failed root', () => {
    const base = { totalJobs: 2, completedJobs: 2, failedJobs: 0, runningJobs: 0, strategy: '' }
    expect(toWorkflowRow({ ...base, rootJob: { id: 'a', type: 't', status: 'completed' } }).failing).toBe(false)
    expect(toWorkflowRow({ ...base, rootJob: { id: 'a', type: 't', status: 'failed' } }).failing).toBe(true)
    expect(toWorkflowRow({ ...base, completedJobs: 1, failedJobs: 1, rootJob: { id: 'a', type: 't', status: 'running' } }).failing).toBe(true)
  })

  test('a missing root or bad date is empty, not a crash', () => {
    const r = toWorkflowRow({ totalJobs: 0, completedJobs: 0, failedJobs: 0, runningJobs: 0, strategy: '' })
    expect(r).toMatchObject({ rootId: '', rootStatus: '', createdAt: null, failing: false })
    expect(toWorkflowRow({ rootJob: { id: 'a', type: 't', status: 's', createdAt: { toDate: () => new Date('x') } }, totalJobs: 0, completedJobs: 0, failedJobs: 0, runningJobs: 0, strategy: '' }).createdAt).toBeNull()
  })
})

describe('URL', () => {
  test('default view (failed first) is a bare hash', () => {
    expect(workflowsHash({ status: '', q: '', sort: 'failed', page: 1 })).toBe('#/workflows')
  })

  test('round-trips every field', () => {
    const view = { status: 'failed', q: 'batch', sort: 'progress' as const, page: 3 }
    expect(workflowsHash(view)).toBe('#/workflows?status=failed&q=batch&sort=progress&page=3')
    expect(parseWorkflowsQuery(workflowsHash(view))).toEqual(view)
  })

  test('newest first is non-default and is written', () => {
    expect(workflowsHash({ status: '', q: '', sort: 'newest', page: 1 })).toBe('#/workflows?sort=newest')
  })

  test('old links still work: search= for q, age for newest first, any known status', () => {
    expect(parseWorkflowsQuery('#/workflows?search=x&sort=age&status=paused')).toEqual({ status: 'paused', q: 'x', sort: 'newest', page: 1 })
  })

  test('garbage falls back to defaults, never throws', () => {
    expect(parseWorkflowsQuery('#/workflows?status=nope&sort=up&page=-2')).toEqual({ status: '', q: '', sort: 'failed', page: 1 })
    expect(parseWorkflowsQuery(undefined as unknown as string).sort).toBe('failed')
  })

  test('the filter row carries a status the four buttons do not have, so the active one is always shown', () => {
    expect(filterOptions('failed')).toBe(STATUS_FILTERS)
    expect(filterOptions('')).toBe(STATUS_FILTERS)
    expect(filterOptions('paused').map((o) => o.value)).toEqual(['', 'failed', 'running', 'completed', 'paused'])
    expect(filterOptions('paused').at(-1)?.label).toBe('Paused')
  })
})

describe('arrangeWorkflows', () => {
  const ok = row({ rootId: 'ok', completed: 10, createdAt: new Date(3000) })
  const bad = row({ rootId: 'bad', failed: 1, createdAt: new Date(1000) })
  const worse = row({ rootId: 'worse', failed: 4, createdAt: new Date(2000) })
  const failedRoot = row({ rootId: 'root-failed', rootStatus: 'failed', failing: true, createdAt: new Date(500) })
  const ids = (rows: WorkflowRow[]) => rows.map((r) => r.rootId)

  test('failed first: failing before healthy, most failed jobs first, newest breaks ties', () => {
    expect(ids(arrangeWorkflows([ok, bad, worse, failedRoot], { q: '', sort: 'failed' }))).toEqual(['worse', 'bad', 'root-failed', 'ok'])
  })

  test('newest first ignores failure', () => {
    expect(ids(arrangeWorkflows([bad, ok, worse], { q: '', sort: 'newest' }))).toEqual(['ok', 'worse', 'bad'])
  })

  test('most failed jobs and most progress', () => {
    expect(ids(arrangeWorkflows([ok, bad, worse], { q: '', sort: 'failures' }))).toEqual(['worse', 'bad', 'ok'])
    const half = row({ rootId: 'half', completed: 5, createdAt: new Date(9000) })
    expect(ids(arrangeWorkflows([half, ok, bad], { q: '', sort: 'progress' }))).toEqual(['ok', 'half', 'bad'])
  })

  test('search by id, type or strategy, case-insensitive', () => {
    const a = row({ rootId: 'AAA', rootType: 'Billing', strategy: 'collect' })
    const b = row({ rootId: 'BBB', rootType: 'Email', strategy: 'race' })
    expect(ids(arrangeWorkflows([a, b], { q: 'bill', sort: 'newest' }))).toEqual(['AAA'])
    expect(ids(arrangeWorkflows([a, b], { q: 'bbb', sort: 'newest' }))).toEqual(['BBB'])
    expect(ids(arrangeWorkflows([a, b], { q: 'RACE', sort: 'newest' }))).toEqual(['BBB'])
    expect(matches(a, '  ')).toBe(true)
  })

  test('does not mutate its input', () => {
    const input = [ok, bad]
    arrangeWorkflows(input, { q: '', sort: 'failed' })
    expect(ids(input)).toEqual(['ok', 'bad'])
  })
})

describe('failedTarget', () => {
  test('the first failed child, never the root', () => {
    const children = [
      { id: 'root', status: 'failed' },
      { id: 'c1', status: 'completed' },
      { id: 'c2', status: 'failed' },
      { id: 'c3', status: 'failed' },
    ]
    expect(failedTarget('root', 'running', children)).toBe('#/jobs/c2')
  })

  test('a failed child is preferred over a failed root: the cause, not the symptom', () => {
    expect(failedTarget('root', 'failed', [{ id: 'c1', status: 'failed' }])).toBe('#/jobs/c1')
  })

  test('a dead-lettered child counts as failed', () => {
    expect(failedTarget('root', 'running', [{ id: 'c1', status: 'pending', deadLetteredAt: new Date() }])).toBe('#/jobs/c1')
  })

  test('a failed root with no failed child opens the root', () => {
    expect(failedTarget('root', 'failed', [{ id: 'c1', status: 'completed' }])).toBe('#/jobs/root')
  })

  test('nothing failed any more opens the workflow', () => {
    expect(failedTarget('root', 'running', [{ id: 'c1', status: 'completed' }])).toBe('#/workflows/root')
  })

  test('ids are encoded', () => {
    expect(failedTarget('r', 'running', [{ id: 'a b', status: 'failed' }])).toBe('#/jobs/a%20b')
  })
})

describe('paging', () => {
  test('pages and the shown range', () => {
    expect(pageCount(0)).toBe(1)
    expect(pageCount(20)).toBe(1)
    expect(pageCount(21)).toBe(2)
    expect(rangeOf(0, 1)).toEqual({ start: 0, end: 0 })
    expect(rangeOf(45, 1)).toEqual({ start: 1, end: 20 })
    expect(rangeOf(45, 3)).toEqual({ start: 41, end: 45 })
  })
})
