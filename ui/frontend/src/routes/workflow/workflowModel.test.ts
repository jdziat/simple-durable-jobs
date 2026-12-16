import { describe, expect, test } from 'vitest'
import { deleteCopy, failedRows, isFailed, MAX_FAILED_ROWS, workflowCrumbs, workflowPollMs } from './workflowModel'

describe('workflowPollMs', () => {
  test('a workflow that does not exist is never polled', () => {
    expect(workflowPollMs({ hasData: true, notFound: true, error: null }, 5000)).toBe(0)
  })
  test('a first load that failed waits for Try again', () => {
    expect(workflowPollMs({ hasData: false, notFound: false, error: '[internal] x' }, 5000)).toBe(0)
  })
  test('a failed poll after data keeps polling, so the page recovers on its own', () => {
    expect(workflowPollMs({ hasData: true, notFound: false, error: 'blip' }, 5000)).toBe(5000)
  })
  test('a healthy workflow polls at the given interval', () => {
    expect(workflowPollMs({ hasData: true, notFound: false, error: null }, 5000)).toBe(5000)
    expect(workflowPollMs({ hasData: false, notFound: false, error: null }, 5000)).toBe(5000)
  })
})

describe('failedRows', () => {
  const job = (id: string, status: string, over: Record<string, unknown> = {}) => ({ id, type: 'Step', status, ...over })

  test('lists failed and dead-lettered jobs with the first line of the error', () => {
    const { rows, more } = failedRows([
      job('aaaaaaaaaaaa', 'completed'),
      job('bbbbbbbbbbbb', 'failed', { lastError: '\npanic: boom\n  at x.go:1' }),
      job('cccccccccccc', 'failed', { deadLetteredAt: new Date() }),
    ])
    expect(rows.map((r) => r.id)).toEqual(['bbbbbbbbbbbb', 'cccccccccccc'])
    expect(rows[0]).toMatchObject({ short: 'bbbbbbbb', reason: 'panic: boom', deadLettered: false })
    expect(rows[1].deadLettered).toBe(true)
    expect(more).toBe(0)
  })

  test('caps the list and counts the rest', () => {
    const jobs = Array.from({ length: MAX_FAILED_ROWS + 4 }, (_, i) => job(`f${i}`, 'failed'))
    const { rows, more } = failedRows(jobs)
    expect(rows).toHaveLength(MAX_FAILED_ROWS)
    expect(more).toBe(4)
  })

  test('no failures, no rows', () => {
    expect(failedRows([job('a', 'running')])).toEqual({ rows: [], more: 0 })
  })
})

describe('workflowCrumbs', () => {
  test('the root route is Workflows / id', () => {
    expect(workflowCrumbs('rootrootroot', 'rootrootroot').map((c) => c.label)).toEqual(['Workflows', 'rootroot'])
  })
  test('a child route names the true root, then the child', () => {
    const c = workflowCrumbs('childchild', 'rootrootroot')
    expect(c.map((x) => x.label)).toEqual(['Workflows', 'Workflow rootroot', 'childchi'])
    expect(c[1].href).toBe('#/workflows/rootrootroot')
  })
  test('before the root is known there is only the id', () => {
    expect(workflowCrumbs('x', null).map((c) => c.label)).toEqual(['Workflows', 'x'])
  })
})

describe('deleteCopy', () => {
  test('says how many children go and that checkpoints go with them', () => {
    const c = deleteCopy([{ status: 'completed' }, { status: 'completed' }, { status: 'failed' }])
    expect(c.body).toBe('Delete this workflow and its 2 child jobs?')
    expect(c.blastRadius).toContain('2 child jobs')
    expect(c.blastRadius).toContain('checkpoints')
  })
  test('warns when jobs are live, because the server does not check status', () => {
    expect(deleteCopy([{ status: 'running' }, { status: 'running' }, { status: 'paused' }]).body).toMatch(/3 jobs are running, waiting or paused.*mid-run/)
    expect(deleteCopy([{ status: 'running' }, { status: 'completed' }]).body).toMatch(/1 job is running/)
  })
  test('singular child', () => {
    expect(deleteCopy([{ status: 'completed' }, { status: 'completed' }]).body).toContain('its 1 child job?')
  })
})

describe('deleteCopy when the tree is cut short (C2)', () => {
  const jobs = [{ status: 'completed' }, { status: 'completed' }, { status: 'completed' }]

  test('a truncated tree says "at least N", never a total, and says jobs beyond the list go too', () => {
    const c = deleteCopy(jobs, true)
    expect(c.body).toBe('Delete this workflow and its at least 2 child jobs (the list is cut short)?')
    expect(c.blastRadius).toContain('at least 2 child jobs')
    expect(c.blastRadius).toContain('beyond the ones listed')
    expect(c.body).not.toMatch(/its 2 child jobs\?/)
  })

  test('"at least 1" stays singular', () => {
    expect(deleteCopy([{ status: 'completed' }, { status: 'completed' }], true).body).toContain('at least 1 child job')
  })

  test('the live-job warning says it only counts the part shown', () => {
    expect(deleteCopy([{ status: 'running' }, { status: 'running' }], true).body).toMatch(/running, waiting or paused in the part shown/)
  })

  test('an intact tree keeps the exact wording', () => {
    expect(deleteCopy(jobs, false).body).toBe('Delete this workflow and its 2 child jobs?')
    expect(deleteCopy(jobs).body).toBe('Delete this workflow and its 2 child jobs?')
  })
})

describe('isFailed', () => {
  test('failed status, or dead-lettered whatever the status string says', () => {
    expect(isFailed({ status: 'failed' })).toBe(true)
    expect(isFailed({ status: 'completed', deadLetteredAt: new Date() })).toBe(true)
    expect(isFailed({ status: 'running', deadLetteredAt: { toDate: () => new Date() } })).toBe(true)
  })

  test('everything else is not', () => {
    for (const status of ['completed', 'running', 'pending', 'cancelled', 'paused', 'waiting']) expect(isFailed({ status })).toBe(false)
    expect(isFailed({ status: 'completed', deadLetteredAt: null })).toBe(false)
    expect(isFailed({ status: 'completed', deadLetteredAt: undefined })).toBe(false)
  })
})
