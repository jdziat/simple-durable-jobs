import { describe, expect, test } from 'vitest'
import {
  confirmCopy, displayStatus, isRunning, jobActions, jobCrumbs, jobPollMs, mapJob, queueHref, relationsOf,
  similarFailedHref, similarLabel, jobHref, workflowHref, restartCaption, restartRisk, similarView, RESTART_RISK, jobViewState, uniqueReason, type FanOutInfo, type JobDetail,
} from './jobModel'

const base = (over: Partial<JobDetail> = {}): JobDetail => ({
  ...mapJob({ id: 'j1', type: 'SendEmail', queue: 'emails', status: 'completed', priority: 0, attempt: 1, maxRetries: 3 }),
  ...over,
})
const dl = () => new Date('2026-12-04T10:00:00Z')

describe('mapJob', () => {
  test('missing optional fields become empty values, never undefined', () => {
    const j = mapJob({ id: 'a', type: 't', queue: 'q', status: 'pending', priority: 1, attempt: 0, maxRetries: 0 })
    expect(j).toMatchObject({ tenant: '', worker: '', lastError: '', parentJobId: '', rootJobId: '', fanOutId: '', fanOutIndex: 0, deadLetterReason: '', metadata: {} })
    expect(j.args).toEqual(new Uint8Array())
    expect(j.createdAt).toBeNull()
  })

  test('an invalid timestamp is null, not an Invalid Date', () => {
    expect(mapJob({ id: 'a', type: 't', queue: 'q', status: 'x', priority: 0, attempt: 0, maxRetries: 0, createdAt: { toDate: () => new Date('nope') } }).createdAt).toBeNull()
  })

  test('metadata is copied, not shared', () => {
    const meta = { a: '1' }
    const j = mapJob({ id: 'a', type: 't', queue: 'q', status: 'x', priority: 0, attempt: 0, maxRetries: 0, metadata: meta })
    meta.a = '2'
    expect(j.metadata.a).toBe('1')
  })
})

describe('status', () => {
  test('dead_lettered_at turns a failed job into a dead-lettered one, and a dead-lettered job is not running', () => {
    expect(displayStatus(base({ status: 'failed', deadLetteredAt: dl() }))).toBe('dead-lettered')
    expect(displayStatus(base({ status: 'failed' }))).toBe('failed')
    expect(isRunning(base({ status: 'running' }))).toBe(true)
    expect(isRunning(base({ status: 'running', deadLetteredAt: dl() }))).toBe(false)
    expect(isRunning(null)).toBe(false)
  })
})

describe('jobPollMs: only a running job polls (terminal states stop the loop)', () => {
  test('a job that does not exist never polls', () => {
    expect(jobPollMs(null, true, 3000)).toBe(0)
  })
  test('nothing loaded yet and not "not found" does not poll either', () => {
    expect(jobPollMs(null, false, 3000)).toBe(0)
  })
  test('a running job polls at the given interval', () => {
    expect(jobPollMs(base({ status: 'running' }), false, 3000)).toBe(3000)
  })
  test.each(['completed', 'failed', 'cancelled', 'pending', 'paused', 'waiting'])('%s does not poll', (status) => {
    expect(jobPollMs(base({ status }), false, 3000)).toBe(0)
  })
  test('a dead-lettered job does not poll even though its status string may say running', () => {
    expect(jobPollMs(base({ status: 'running', deadLetteredAt: dl() }), false, 3000)).toBe(0)
  })
  test('not found wins over a stale running job', () => {
    expect(jobPollMs(base({ status: 'running' }), true, 3000)).toBe(0)
  })
})

describe('jobActions: one bar, per state', () => {
  const kinds = (over: Partial<JobDetail>) => jobActions(base(over)).map((a) => a.kind)

  test.each([
    ['failed', {}, ['retry', 'delete']],
    ['dead-lettered', { status: 'failed', deadLetteredAt: dl() }, ['requeue', 'delete']],
    ['running', { status: 'running' }, ['pause', 'cancel', 'delete']],
    ['pending', { status: 'pending' }, ['pause', 'delete']],
    ['paused', { status: 'paused' }, ['resume', 'delete']],
    ['completed', { status: 'completed' }, ['delete']],
    ['cancelled', { status: 'cancelled' }, ['delete']],
  ])('%s', (name, over, expected) => {
    const status = name === 'failed' ? { status: 'failed' } : {}
    expect(kinds({ ...status, ...(over as Partial<JobDetail>) })).toEqual(expected)
  })

  test('Requeue appears exactly once (the dead-letter box no longer carries a second one)', () => {
    expect(jobActions(base({ status: 'failed', deadLetteredAt: dl() })).filter((a) => a.kind === 'requeue')).toHaveLength(1)
  })

  test('Retry and Requeue are the primary action of a failed job; Pause is secondary; Cancel and Delete are the quiet red ones', () => {
    const variant = (over: Partial<JobDetail>, kind: string) => jobActions(base(over)).find((a) => a.kind === kind)?.variant
    expect(variant({ status: 'failed' }, 'retry')).toBe('primary')
    expect(variant({ status: 'failed', deadLetteredAt: dl() }, 'requeue')).toBe('primary')
    expect(variant({ status: 'running' }, 'pause')).toBe('secondary')
    expect(variant({ status: 'paused' }, 'resume')).toBe('secondary')
    expect(variant({ status: 'running' }, 'cancel')).toBe('destructive')
    expect(variant({ status: 'failed' }, 'delete')).toBe('destructive')
    // Exactly one primary on the bar.
    expect(jobActions(base({ status: 'failed' })).filter((a) => a.variant === 'primary')).toHaveLength(1)
    expect(jobActions(base({ status: 'completed' })).filter((a) => a.variant === 'primary')).toHaveLength(0)
  })

  test('B1: the caption names the real risk, and only when it is true', () => {
    const started = { startedAt: new Date() }
    expect(restartCaption(started, 3)).toBe('Restarts from the beginning. Saved checkpoints are cleared, so steps with side effects (charges, emails) run again.')
    expect(restartCaption(started, 1)).toContain('side effects (charges, emails) run again')
    // Nothing to clear: no scary sentence.
    expect(restartCaption(started, 0)).toBe('Restarts the job.')
    expect(restartCaption({ startedAt: null }, 5)).toBe('Restarts the job.')
  })

  test('the risk flag and the caption agree: the long text is exactly the risky case', () => {
    const started = { startedAt: new Date() }
    for (const [job, n] of [[started, 3], [started, 0], [{ startedAt: null }, 4]] as const) {
      expect(restartCaption(job, n).startsWith('Restarts from the beginning.')).toBe(restartRisk(job, n))
    }
    expect(restartRisk(started, 1)).toBe(true)
    expect(restartRisk(started, 0)).toBe(false)
  })

  test('B1: the Requeue confirm uses the same risk sentence as the caption', () => {
    expect(confirmCopy('requeue', { id: 'j', status: 'failed' }).body).toContain(RESTART_RISK)
    expect(restartCaption({ startedAt: new Date() }, 2)).toContain(RESTART_RISK)
  })

  test('destructive actions say so, and cancel/delete/requeue confirm while retry/pause/resume do not', () => {
    const all = jobActions(base({ status: 'running' }))
    expect(all.find((a) => a.kind === 'cancel')?.variant).toBe('destructive')
    expect(all.find((a) => a.kind === 'delete')?.confirms).toBe(true)
    expect(all.find((a) => a.kind === 'pause')?.confirms).toBe(false)
    expect(jobActions(base({ status: 'failed' }))[0]).toMatchObject({ kind: 'retry', confirms: false, className: 'btn-retry' })
  })

  test('retry and requeue tooltips say checkpoints are cleared (the same safety copy as the list)', () => {
    expect(jobActions(base({ status: 'failed' }))[0].hint).toMatch(/checkpoints are cleared/)
    expect(jobActions(base({ status: 'failed', deadLetteredAt: dl() }))[0].hint).toMatch(/checkpoints are deleted/)
  })
})

describe('confirmCopy', () => {
  test('requeue says it replays from scratch, names the typed word, and is not a red destructive box (D8)', () => {
    const c = confirmCopy('requeue', { id: 'j', status: 'failed' })
    expect(c.body).toContain('replays the job FROM SCRATCH')
    expect(c.body).toContain('already succeeded')
    expect(c.body).toMatch(/idempotent/)
    expect(c.confirmWord).toBe('REQUEUE')
    expect(c.tone).toBe('neutral')
    expect(c.blastRadius).toBe('')
    expect(c.scope).toContain('Requeues j')
  })

  test('the requeue copy is short and no longer advertises the CLI', () => {
    const c = confirmCopy('requeue', { id: 'j', status: 'failed' })
    expect(c.body).not.toMatch(/sdj|dlq|CLI/)
    expect(c.body.length).toBeLessThan(320)
  })

  test('deleting a running job warns that the worker may still be mid-run and recommends cancelling first; a finished job does neither', () => {
    const running = confirmCopy('delete', { id: 'j', status: 'running' })
    expect(running.body).toMatch(/does not check status.*mid-run/)
    expect(running.cancelFirst).toBe(true)
    expect(confirmCopy('delete', { id: 'j', status: 'paused' }).body).toMatch(/mid-run/)
    expect(confirmCopy('delete', { id: 'j', status: 'paused' }).cancelFirst).toBe(false)
    const done = confirmCopy('delete', { id: 'j', status: 'completed' })
    expect(done.body).toBe('Delete this job permanently?')
    expect(done.cancelFirst).toBe(false)
  })

  test('delete and cancel keep the wording the e2e suite and the list use, and a red confirm', () => {
    expect(confirmCopy('delete', { id: 'abc', status: 'failed' }).blastRadius).toContain('Permanently deletes job abc')
    expect(confirmCopy('delete', { id: 'abc', status: 'failed' }).tone).toBe('danger')
    expect(confirmCopy('cancel', { id: 'abc', status: 'running' }).body).toContain('cooperatively')
    expect(confirmCopy('cancel', { id: 'abc', status: 'running' }).tone).toBe('danger')
  })
})

describe('relationsOf', () => {
  const fo = (over: Partial<FanOutInfo> = {}): FanOutInfo => ({ id: 'f1', parentJobId: 'root', status: 'running', totalCount: 5, completedCount: 2, failedCount: 1, ...over })

  test('a standalone job links to its queue and to failed jobs of its type, and nothing else', () => {
    const r = relationsOf(base(), null)
    expect(r.parent).toBeNull()
    expect(r.root).toBeNull()
    expect(r.workflow).toBeNull()
    expect(r.queue?.href).toBe('#/jobs?all=1&queue=emails')
    expect(r.similarFailed).toEqual({ label: 'Failed SendEmail jobs', href: '#/jobs?status=attention&type=SendEmail', count: null })
  })

  test('the similar-failures link carries the count when it is known (D13)', () => {
    expect(relationsOf(base(), null, 7).similarFailed).toEqual({ label: 'Failed SendEmail jobs (7)', href: '#/jobs?status=attention&type=SendEmail', count: 7 })
    expect(relationsOf(base(), null, 0).similarFailed?.label).toBe('Failed SendEmail jobs (0)')
    expect(relationsOf(base(), null, 12_345).similarFailed?.label).toBe(`Failed SendEmail jobs (${(12_345).toLocaleString()})`)
    expect(similarLabel('T', null)).toBe('Failed T jobs')
  })

  test('a child links to its parent and root explicitly, and to the workflow', () => {
    const r = relationsOf(base({ id: 'c', parentJobId: 'p', rootJobId: 'root', fanOutId: 'f1', fanOutIndex: 1 }), { rootId: 'root', fanOuts: [fo()], children: [] })
    expect(r.parent).toEqual({ label: 'Parent job', href: '#/jobs/p', id: 'p' })
    expect(r.root).toEqual({ label: 'Root job', href: '#/jobs/root', id: 'root' })
    expect(r.workflow?.href).toBe('#/workflows/root')
    expect(r.fanOutChild).toBe('Child 2 of 5 in its fan-out')
  })

  test('when the parent IS the root, the root is not listed twice', () => {
    const r = relationsOf(base({ id: 'c', parentJobId: 'root', rootJobId: 'root' }), { rootId: 'root', fanOuts: [], children: [] })
    expect(r.parent?.id).toBe('root')
    expect(r.root).toBeNull()
  })

  test('the workflow root links to the workflow and lists its own fan-outs', () => {
    const r = relationsOf(base({ id: 'root' }), { rootId: 'root', fanOuts: [fo(), fo({ id: 'other', parentJobId: 'x' })], children: [] })
    expect(r.workflow?.href).toBe('#/workflows/root')
    expect(r.ownFanOuts.map((o) => o.label)).toEqual(['2/5 completed, 1 failed'])
  })

  test('hrefs encode what they carry (ids included)', () => {
    expect(queueHref('a b&c')).toBe('#/jobs?all=1&queue=a+b%26c')
    expect(similarFailedHref('A&B')).toBe('#/jobs?status=attention&type=A%26B')
    expect(jobHref('a b/c?d#e')).toBe('#/jobs/a%20b%2Fc%3Fd%23e')
    expect(workflowHref('a b/c')).toBe('#/workflows/a%20b%2Fc')
    expect(relationsOf(base({ parentJobId: 'p/1' }), null).parent?.href).toBe('#/jobs/p%2F1')
  })

  test('an empty queue or type yields no link', () => {
    const r = relationsOf(base({ queue: '', type: '' }), null)
    expect(r.queue).toBeNull()
    expect(r.similarFailed).toBeNull()
  })
})

describe('jobCrumbs', () => {
  test('the Jobs crumb returns to the list the reader had; through history when they came from it', () => {
    const c = jobCrumbs({ id: '0123456789abcdef', listHash: '#/jobs?status=failed', cameFromList: true })
    expect(c[0]).toEqual({ label: 'Jobs', href: '#/jobs?status=failed', back: true })
    expect(c[c.length - 1]).toEqual({ label: '01234567', mono: true })
  })

  test('a child shows its workflow between the list and itself', () => {
    const c = jobCrumbs({ id: 'child0000', listHash: '#/jobs', cameFromList: false, workflowRootId: 'rootrootroot' })
    expect(c.map((x) => x.label)).toEqual(['Jobs', 'Workflow rootroot', 'child000'])
    expect(c[1].href).toBe('#/workflows/rootrootroot')
    expect(c[0].back).toBe(false)
  })

  test('the root itself gets no workflow crumb', () => {
    expect(jobCrumbs({ id: 'r', listHash: '#/jobs', cameFromList: false, workflowRootId: 'r', isRoot: true }).map((x) => x.label)).toEqual(['Jobs', 'r'])
  })
})

describe('jobViewState: a page on screen beats an error (F1)', () => {
  const base = { loading: false, notFound: false, hasError: false, hasJob: false }

  test('an error WITH a job on screen keeps the job and flags it stale', () => {
    expect(jobViewState({ ...base, hasError: true, hasJob: true })).toEqual({ kind: 'ready', stale: true })
  })

  test('an error with nothing to show is the failed page', () => {
    expect(jobViewState({ ...base, hasError: true })).toEqual({ kind: 'failed', stale: false })
  })

  test('a good read is ready and not stale', () => {
    expect(jobViewState({ ...base, hasJob: true })).toEqual({ kind: 'ready', stale: false })
  })

  test('missing and loading win in their own cases', () => {
    expect(jobViewState({ ...base, notFound: true, hasError: true })).toEqual({ kind: 'missing', stale: false })
    expect(jobViewState({ ...base, loading: true, hasJob: true }).kind).toBe('loading')
    expect(jobViewState(base).kind).toBe('loading')
  })

  test('a reload in flight on the FAILED page keeps the failed page (so its Reload button can say Reloading)', () => {
    expect(jobViewState({ ...base, loading: true, hasError: true })).toEqual({ kind: 'failed', stale: false })
    // ...but a first load (no error yet) and a foreground reload of a good page are still the skeleton.
    expect(jobViewState({ ...base, loading: true }).kind).toBe('loading')
    expect(jobViewState({ ...base, loading: true, hasError: true, hasJob: true }).kind).toBe('loading')
  })
})

describe('uniqueReason: the dead-letter strip does not repeat the error above it', () => {
  test('the server\'s "reason: last error" keeps only the reason', () => {
    expect(uniqueReason('max retries exhausted: rate limit exceeded, retry after 60s', 'rate limit exceeded, retry after 60s')).toBe('max retries exhausted')
    expect(uniqueReason('rate limit exceeded after max retries', 'rate limit exceeded')).toBe('after max retries')
  })

  test('a reason that is only the error leaves nothing to repeat', () => {
    expect(uniqueReason('boom', 'boom')).toBe('')
    expect(uniqueReason('  boom ', 'boom')).toBe('')
  })

  test('an unrelated reason, or no error to compare with, is kept whole', () => {
    expect(uniqueReason('manually dead-lettered by ops', 'boom')).toBe('manually dead-lettered by ops')
    expect(uniqueReason('max retries exhausted', '')).toBe('max retries exhausted')
    expect(uniqueReason('', 'boom')).toBe('')
  })
})

describe('similarView: a count of zero is not a link', () => {
  test('a job that is not failed and a type with no failures: plain words, never a link to an empty list', () => {
    expect(similarView('GenerateReport', 0, false)).toEqual({ kind: 'none', text: 'No other failed GenerateReport jobs' })
  })

  test('a failed job counts itself: one failure of its type means no OTHER failed job', () => {
    expect(similarView('SendEmail', 1, true)).toEqual({ kind: 'none', text: 'No other failed SendEmail jobs' })
    expect(similarView('SendEmail', 5, true)).toMatchObject({ kind: 'link', label: 'Failed SendEmail jobs (5)', href: '#/jobs?status=attention&type=SendEmail' })
  })

  test('a count of one on a job that is NOT failed is a real other job: a link', () => {
    expect(similarView('SendEmail', 1, false)).toMatchObject({ kind: 'link', label: 'Failed SendEmail jobs (1)' })
  })

  test('an unknown count still links (the list can answer it); no type shows nothing', () => {
    expect(similarView('SendEmail', null, true)).toMatchObject({ kind: 'link', label: 'Failed SendEmail jobs' })
    expect(similarView('', 3, false)).toBeNull()
  })
})
