import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'

// The Workflows list controller: which changes ask the server (status, page) and which only reorder
// what was loaded (search, sort), and what "Open failed job" does.

const fake = vi.hoisted(() => ({ listWorkflows: vi.fn(), getWorkflow: vi.fn(), watchEvents: vi.fn() }))
vi.mock('../../lib/client', () => ({ jobsClient: fake }))
const pushed = vi.hoisted(() => [] as { kind: string; msg: string }[])
vi.mock('../../lib/stores/toast.svelte', () => ({ toast: { push: (t: { kind: string; msg: string }) => pushed.push(t) } }))

import { createWorkflowsPage } from './workflowsPage.svelte'

const wf = (id: string, over: Record<string, unknown> = {}) => ({
  rootJob: { id, type: 'Batch', status: 'running', createdAt: { toDate: () => new Date(1000) } },
  totalJobs: 10, completedJobs: 4, failedJobs: 0, runningJobs: 6, strategy: 'collect', ...over,
})
const answer = (workflows: ReturnType<typeof wf>[], total = workflows.length) => ({ workflows, total: BigInt(total) })

let hash = ''
let replaced: string[] = []
beforeEach(() => {
  hash = ''
  replaced = []
  pushed.length = 0
  for (const f of Object.values(fake)) f.mockReset()
  vi.stubGlobal('window', {
    get location() { return { get hash() { return hash }, set hash(v: string) { hash = v } } },
    history: { state: null, replaceState: (_s: unknown, _t: string, url: string) => { hash = url; replaced.push(url) } },
    addEventListener: () => {},
    removeEventListener: () => {},
  })
})
afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

async function loaded(workflows: ReturnType<typeof wf>[], total?: number, startHash = '') {
  hash = startHash
  fake.listWorkflows.mockImplementation(async () => answer(workflows, total))
  const page = createWorkflowsPage()
  await page.reload()
  return page
}

describe('what asks the server', () => {
  test('a status filter asks with that status from page 1, and pushes the URL', async () => {
    const page = await loaded([wf('a')], 45, '#/workflows?page=3')
    expect(fake.listWorkflows).toHaveBeenLastCalledWith({ page: 3, limit: 20, status: '' }, expect.anything())
    page.setStatus('failed')
    await vi.waitFor(() => expect(fake.listWorkflows).toHaveBeenLastCalledWith({ page: 1, limit: 20, status: 'failed' }, expect.anything()))
    expect(hash).toBe('#/workflows?status=failed')
    expect(page.view.page).toBe(1)
  })

  test('choosing the status already shown asks nothing', async () => {
    const page = await loaded([wf('a')])
    const reads = fake.listWorkflows.mock.calls.length
    page.setStatus('')
    expect(fake.listWorkflows.mock.calls.length).toBe(reads)
  })

  test('search and sort only reorder the loaded page: no request', async () => {
    vi.useFakeTimers()
    const page = await loaded([wf('a'), wf('b', { rootJob: { id: 'b', type: 'Billing', status: 'running', createdAt: { toDate: () => new Date(2000) } } })])
    const reads = fake.listWorkflows.mock.calls.length
    page.setQuery('bill')
    page.setSort('newest')
    vi.advanceTimersByTime(300)
    expect(fake.listWorkflows.mock.calls.length).toBe(reads)
    expect(page.rows.map((r) => r.rootId)).toEqual(['b'])
    expect(replaced.at(-1)).toBe('#/workflows?q=bill&sort=newest')
  })

  test('paging asks for that page, is bounded by the page count, and pushes', async () => {
    const page = await loaded([wf('a')], 45)
    expect(page.totalPages).toBe(3)
    page.goToPage(2)
    await vi.waitFor(() => expect(fake.listWorkflows).toHaveBeenLastCalledWith({ page: 2, limit: 20, status: '' }, expect.anything()))
    expect(hash).toBe('#/workflows?page=2')
    const reads = fake.listWorkflows.mock.calls.length
    page.goToPage(99)
    await vi.waitFor(() => expect(fake.listWorkflows.mock.calls.length).toBe(reads + 1))
    expect(page.view.page).toBe(3)
    page.goToPage(0)
    expect(page.view.page).toBe(1)
  })

  test('a page past the last one (the list shrank, or a stale link) moves to the last page, in place, and asks again', async () => {
    fake.listWorkflows.mockImplementation(async (req: { page: number }) => answer(req.page > 2 ? [] : [wf('a')], 30))
    hash = '#/workflows?page=9'
    const page = createWorkflowsPage()
    await page.reload()
    expect(fake.listWorkflows.mock.calls.map((c) => c[0].page)).toEqual([9, 2])
    expect(page.view.page).toBe(2)
    expect(page.rows.map((r) => r.rootId)).toEqual(['a'])
    // A correction, not a history entry: the URL was replaced.
    expect(replaced.at(-1)).toBe('#/workflows?page=2')
  })

  test('a total that shrinks to nothing lands on page 1', async () => {
    fake.listWorkflows.mockImplementation(async () => answer([], 0))
    hash = '#/workflows?page=4'
    const page = createWorkflowsPage()
    await page.reload()
    expect(page.view.page).toBe(1)
    expect(replaced.at(-1)).toBe('#/workflows')
  })

  test('clearing returns to the default view and asks for it', async () => {
    const page = await loaded([wf('a')], 45, '#/workflows?status=failed&q=x&sort=progress&page=2')
    page.clearFilters()
    await vi.waitFor(() => expect(fake.listWorkflows).toHaveBeenLastCalledWith({ page: 1, limit: 20, status: '' }, expect.anything()))
    expect(page.view).toEqual({ status: '', q: '', sort: 'failed', page: 1 })
    expect(page.filtered).toBe(false)
  })
})

describe('failed first', () => {
  test('failing workflows lead the list by default, whatever order the server sent', async () => {
    const page = await loaded([wf('ok'), wf('bad', { failedJobs: 2, completedJobs: 2, runningJobs: 0 })])
    expect(page.rows.map((r) => r.rootId)).toEqual(['bad', 'ok'])
    page.setSort('newest')
    expect(page.view.sort).toBe('newest')
  })
})

describe('Back and Forward', () => {
  test('a changed status or page in the hash is a new question; an own write is not', async () => {
    const page = await loaded([wf('a')], 45)
    page.setStatus('failed')
    await vi.waitFor(() => expect(fake.listWorkflows).toHaveBeenLastCalledWith({ page: 1, limit: 20, status: 'failed' }, expect.anything()))
    const reads = fake.listWorkflows.mock.calls.length
    const before = page.view
    page.onHashChange()
    expect(fake.listWorkflows.mock.calls.length).toBe(reads)
    // Its own write is recognised and left alone: the same view object, not a re-parse of it.
    expect(page.view).toBe(before)
    hash = '#/workflows'
    page.onHashChange()
    await vi.waitFor(() => expect(fake.listWorkflows.mock.calls.length).toBe(reads + 1))
    expect(page.view.status).toBe('')
  })

  test('a sort-only change in the hash reorders without asking, and a workflow detail hash is ignored', async () => {
    const page = await loaded([wf('a')])
    const reads = fake.listWorkflows.mock.calls.length
    hash = '#/workflows?sort=progress'
    page.onHashChange()
    expect(page.view.sort).toBe('progress')
    hash = '#/workflows/abc'
    page.onHashChange()
    expect(page.view.sort).toBe('progress')
    expect(fake.listWorkflows.mock.calls.length).toBe(reads)
  })
})

describe('Open failed job', () => {
  const failing = wf('root', { failedJobs: 1, completedJobs: 3, runningJobs: 0 })

  test('asks for the tree and goes to the first failed child', async () => {
    const page = await loaded([failing])
    fake.getWorkflow.mockResolvedValue({ children: [{ id: 'c1', status: 'completed' }, { id: 'c2', status: 'failed' }] })
    await page.openFailed(page.rows[0])
    expect(fake.getWorkflow).toHaveBeenCalledWith({ jobId: 'root' })
    expect(hash).toBe('#/jobs/c2')
  })

  test('falls back to the workflow when no child is failed any more', async () => {
    const page = await loaded([failing])
    fake.getWorkflow.mockResolvedValue({ children: [{ id: 'c1', status: 'completed' }] })
    await page.openFailed(page.rows[0])
    expect(hash).toBe('#/workflows/root')
  })

  test('a failure toasts in plain words, goes nowhere and frees the button', async () => {
    const page = await loaded([failing])
    fake.getWorkflow.mockRejectedValue(new Error('[unavailable] blip'))
    await page.openFailed(page.rows[0])
    expect(hash).toBe('')
    expect(pushed).toEqual([{ kind: 'err', msg: "Couldn't open the failed job: blip" }])
    expect(page.isOpening('root')).toBe(false)
  })

  test('a second click while the first is looking sends nothing', async () => {
    const page = await loaded([failing])
    let release!: (v: unknown) => void
    fake.getWorkflow.mockReturnValue(new Promise((r) => { release = r }))
    const first = page.openFailed(page.rows[0])
    expect(page.isOpening('root')).toBe(true)
    await page.openFailed(page.rows[0])
    expect(fake.getWorkflow).toHaveBeenCalledTimes(1)
    release({ children: [] })
    await first
  })
})

describe('list state', () => {
  test('a later failure keeps the page and says refreshFailed', async () => {
    fake.listWorkflows.mockRejectedValue(new Error('[unavailable] down'))
    const page = createWorkflowsPage()
    await page.reload()
    expect(page.hasData).toBe(false)
    expect(page.refreshFailed).toBe(false)
    fake.listWorkflows.mockResolvedValue(answer([wf('a')]))
    await page.reload()
    fake.listWorkflows.mockRejectedValue(new Error('[unavailable] down'))
    await page.reload()
    expect(page.refreshFailed).toBe(true)
    expect(page.rows).toHaveLength(1)
  })

  test('the shown range follows the page and the total', async () => {
    const page = await loaded([wf('a')], 45, '#/workflows?page=3')
    expect(page.range).toEqual({ start: 41, end: 45 })
  })
})
