import { describe, expect, test } from 'vitest'
import { describeActive, isActiveStatus, describeScope, describeWhere, groupFailures, isRetryable, retryDisabledReason, skipReasonText, typeCountOf } from './jobsBulk'

const item = (id: string, status: string, type = 'SendEmail', queue = 'default') => ({ id, type, queue, status })

describe('describeScope (D1)', () => {
  test('one status names it: "3 pending jobs"', () => {
    expect(describeScope([item('a', 'pending'), item('b', 'pending'), item('c', 'pending')]).noun).toBe('3 pending jobs')
    expect(describeScope([item('a', 'failed')]).noun).toBe('1 failed job')
  })

  test('mixed statuses are itemised, largest first', () => {
    expect(describeScope([item('a', 'failed'), item('b', 'pending'), item('c', 'failed')]).noun).toBe('3 jobs (2 failed, 1 pending)')
  })

  test('ids we hold no details for are counted as not shown, never silently dropped', () => {
    const scope = describeScope([item('a', 'failed')], 4)
    expect(scope.unknown).toBe(3)
    expect(scope.noun).toBe('4 jobs (1 failed, 3 not shown)')
  })

  test('where: queues and a sample of types', () => {
    const items = [item('a', 'failed', 'A', 'q1'), item('b', 'failed', 'B', 'q2'), item('c', 'failed', 'C', 'q1'), item('d', 'failed', 'D', 'q1')]
    const scope = describeScope(items)
    expect(describeWhere(scope, typeCountOf(items))).toBe('queues: q1, q2 · types: A, B, C +1 more')
  })
})

describe('skipReasonText (D2)', () => {
  test.each([
    ['not found', 'delete', '', 'The job no longer exists.'],
    ['running', 'delete', '', 'The job is running.'],
    ['workflow parent (delete the workflow instead)', 'delete', '', 'A workflow parent: delete the workflow instead.'],
    ['fan-out sub-job of a non-terminal parent (delete once the parent finishes)', 'delete', '', 'Part of a workflow that is still running; delete it once the workflow finishes.'],
    ['fan-out sub-job (retry its parent)', 'retry', '', 'Part of a workflow: retry the parent job instead.'],
    ['unsupported by storage', 'retry', '', 'This server does not support that action.'],
    ['invalid id', 'retry', '', 'The job id is not valid.'],
    ['cannot retry: status is pending', 'retry', '', 'pending jobs cannot be retried (only failed or cancelled jobs can).'],
  ] as const)('%s', (raw, action, status, plain) => {
    expect(skipReasonText(raw, action, status)).toBe(plain)
  })

  test('a bare "internal error" on a retry is explained by the job status when it is known', () => {
    expect(skipReasonText('internal error', 'retry', 'pending')).toBe('pending jobs cannot be retried (only failed or cancelled jobs can).')
  })

  test('an unknown reason is never shown raw without context', () => {
    expect(skipReasonText('internal error', 'delete')).toBe('The server could not process this job (internal error).')
    expect(skipReasonText('', 'retry')).toBe('The server could not process this job (no reason given).')
    expect(skipReasonText('disk on fire', 'retry', 'failed')).toBe('The server could not process this job (disk on fire).')
  })
})

describe('retry availability (D2)', () => {
  test('failed, dead-lettered and cancelled jobs can be retried; nothing else', () => {
    for (const s of ['failed', 'dead-lettered', 'cancelled']) expect(isRetryable({ status: s })).toBe(true)
    for (const s of ['pending', 'running', 'completed', 'paused', 'waiting']) expect(isRetryable({ status: s })).toBe(false)
  })

  test('a selection with nothing retryable says why', () => {
    const reason = retryDisabledReason([item('a', 'pending'), item('b', 'running')], 2)
    expect(reason).toMatch(/Only failed or cancelled jobs can be retried/)
    expect(reason).toMatch(/pending, running/)
  })

  test('one retryable job is enough; an unknown part of the selection never blocks', () => {
    expect(retryDisabledReason([item('a', 'pending'), item('b', 'failed')], 2)).toBe('')
    expect(retryDisabledReason([item('a', 'pending')], 3)).toBe('')
    expect(retryDisabledReason([], 0)).toBe('')
  })
})

describe('groupFailures (D5)', () => {
  test('top types with counts, most common first, never more than asked', () => {
    // First-seen order (D, B, A) differs from count order, so a missing sort cannot pass.
    const rows = ['D', 'B', 'A', 'A', 'A', 'B', 'C', 'E'].map((type) => ({ type }))
    expect(groupFailures(rows, 3)).toEqual([{ type: 'A', count: 3 }, { type: 'B', count: 2 }, { type: 'D', count: 1 }])
    expect(groupFailures([], 3)).toEqual([])
  })
})

describe('active statuses (one-way door)', () => {
  test('running, waiting, retrying and paused are active; terminal and pending are not', () => {
    for (const s of ['running', 'waiting', 'retrying', 'paused']) expect(isActiveStatus(s)).toBe(true)
    for (const s of ['pending', 'completed', 'failed', 'dead-lettered', 'cancelled']) expect(isActiveStatus(s)).toBe(false)
  })

  test('the excluded set is described by status', () => {
    expect(describeActive([item('a', 'running'), item('b', 'running'), item('c', 'paused')])).toBe('2 running, 1 paused')
  })
})
