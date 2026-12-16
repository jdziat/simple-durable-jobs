import { afterEach, describe, expect, test, vi } from 'vitest'
import { mockEventListenerCount, mockJobsClient } from './mock-client'

// Packet I: an empty sort_key means "use the server's per-view default" — the
// mock client mirrors the real backend (dead_lettered_at desc for the
// dead-letter view, created_at desc everywhere else) so the published demo and
// e2e exercise the same behavior the dashboard relies on.

function ms(t: { toDate(): Date } | undefined): number {
  return t ? t.toDate().getTime() : 0
}

describe('mockJobsClient.listJobs sort defaults', () => {
  test('empty sort_key on the default view orders by created_at desc', async () => {
    const resp = await mockJobsClient.listJobs({})
    expect(resp.jobs.length).toBeGreaterThan(1)
    for (let i = 1; i < resp.jobs.length; i++) {
      expect(ms(resp.jobs[i - 1].createdAt)).toBeGreaterThanOrEqual(ms(resp.jobs[i].createdAt))
    }
  })

  test('empty sort_key on the dead-letter view orders by dead_lettered_at desc', async () => {
    const resp = await mockJobsClient.listJobs({ status: 'dead-lettered' })
    // The seed has >=2 dead-lettered jobs whose dead_lettered_at order DIFFERS
    // from their created_at order, so this asserts the per-view default rather
    // than trivially passing on a single row.
    expect(resp.jobs.length).toBeGreaterThanOrEqual(2)
    for (const j of resp.jobs) {
      expect(j.deadLetteredAt).toBeDefined() // only dead-lettered jobs, never created_at-forced
    }
    for (let i = 1; i < resp.jobs.length; i++) {
      expect(ms(resp.jobs[i - 1].deadLetteredAt)).toBeGreaterThanOrEqual(ms(resp.jobs[i].deadLetteredAt))
    }
    // Guard against a regression to created_at sort: the dead_lettered_at order
    // must NOT coincide with the created_at order (the seed is built so they differ).
    const byDeadLettered = resp.jobs.map((j) => j.id)
    const byCreated = [...resp.jobs].sort((a, b) => ms(b.createdAt) - ms(a.createdAt)).map((j) => j.id)
    expect(byDeadLettered).not.toEqual(byCreated)
  })

  test('an explicit sort_key overrides the default', async () => {
    const resp = await mockJobsClient.listJobs({ sortKey: 'type', sortDir: 'asc' })
    expect(resp.jobs.length).toBeGreaterThan(1)
    for (let i = 1; i < resp.jobs.length; i++) {
      expect(resp.jobs[i - 1].type.localeCompare(resp.jobs[i].type)).toBeLessThanOrEqual(0)
    }
  })
})

describe('mockJobsClient.watchEvents', () => {
  test('streams simulation events as they happen and ends cleanly on abort', async () => {
    // A fresh module instance: the simulation timer is a once-only singleton, and
    // the other tests in this file may already have started it on real timers.
    vi.resetModules()
    vi.useFakeTimers()
    try {
      const { mockJobsClient: fresh } = await import('./mock-client')
      const ctl = new AbortController()
      const seen: string[] = []
      const consumer = (async () => {
        for await (const event of fresh.watchEvents({}, { signal: ctl.signal })) {
          seen.push(event.type)
        }
      })()
      // The simulation ticks every 3s; each tick starts and finishes jobs.
      await vi.advanceTimersByTimeAsync(3100)
      const real = seen.filter((type) => type !== 'heartbeat')
      expect(real.length).toBeGreaterThan(0)
      for (const type of real) expect(type).toMatch(/^(job|queue)\.[a-z]+$/)
      ctl.abort()
      await consumer
      const after = seen.length
      await vi.advanceTimersByTimeAsync(30_000)
      expect(seen.length).toBe(after)
      expect(vi.getTimerCount()).toBeLessThanOrEqual(1) // only the simulation tick; the heartbeat timer is gone
    } finally {
      vi.useRealTimers()
    }
  })

  test('a user action emits its event, so the live path is exercised in the demo', async () => {
    // Independent of the module-level simulation singleton: a fresh module on fake
    // timers, so no ticker from an earlier test can emit or race here.
    vi.resetModules()
    vi.useFakeTimers()
    try {
      const { mockJobsClient: fresh } = await import('./mock-client')
      const ctl = new AbortController()
      const seen: string[] = []
      const consumer = (async () => {
        for await (const event of fresh.watchEvents({}, { signal: ctl.signal })) {
          seen.push(`${event.type}:${event.queue}`)
        }
      })()
      await vi.advanceTimersByTimeAsync(0)
      await fresh.pauseQueue({ name: 'emails' })
      await vi.advanceTimersByTimeAsync(0)
      ctl.abort()
      await consumer
      expect(seen).toContain('queue.paused:emails')
    } finally {
      vi.useRealTimers()
    }
  })

  test('N6: an already-aborted signal ends at once, and an abort while parked ends the stream', async () => {
    const pre = new AbortController()
    pre.abort()
    const events: unknown[] = []
    for await (const e of mockJobsClient.watchEvents({}, { signal: pre.signal })) events.push(e)
    expect(events).toEqual([])

    const ctl = new AbortController()
    const done = (async () => {
      for await (const e of mockJobsClient.watchEvents({}, { signal: ctl.signal })) void e
    })()
    await Promise.resolve()
    ctl.abort()
    await expect(done).resolves.toBeUndefined()
  })

  test('N6: a consumer that stops early releases its listener', async () => {
    const before = mockEventListenerCount()
    const ctl = new AbortController()
    const seen: string[] = []
    const consumer = (async () => {
      for await (const event of mockJobsClient.watchEvents({}, { signal: ctl.signal })) {
        if (event.type === 'heartbeat') continue
        seen.push(event.type)
        break // stops early: no abort, the generator's finally must still run
      }
    })()
    await Promise.resolve()
    expect(mockEventListenerCount()).toBe(before + 1)
    await mockJobsClient.pauseQueue({ name: 'default' })
    await consumer
    await mockJobsClient.resumeQueue({ name: 'default' })
    expect(seen).toEqual(['queue.paused'])
    expect(mockEventListenerCount()).toBe(before)
  })
})

describe('mockJobsClient.watchEvents heartbeats', () => {
  test('a heartbeat arrives on open and then every 10s, like the real server', async () => {
    vi.resetModules()
    vi.useFakeTimers()
    try {
      const { mockJobsClient: fresh } = await import('./mock-client')
      const ctl = new AbortController()
      const types: string[] = []
      const consumer = (async () => {
        for await (const event of fresh.watchEvents({}, { signal: ctl.signal })) types.push(event.type)
      })()
      await vi.advanceTimersByTimeAsync(0)
      expect(types[0]).toBe('heartbeat')
      const before = types.filter((t) => t === 'heartbeat').length
      await vi.advanceTimersByTimeAsync(10_000)
      expect(types.filter((t) => t === 'heartbeat').length).toBeGreaterThan(before)
      ctl.abort()
      await consumer
    } finally {
      vi.useRealTimers()
    }
  })
})

describe('mockJobsClient bulk stubs', () => {
  test('bulkRetryJobs retries failed jobs and reports every skipped id with a reason', async () => {
    const failed = (await mockJobsClient.listJobs({ status: 'failed' })).jobs[0]
    expect(failed).toBeDefined()
    const resp = await mockJobsClient.bulkRetryJobs({ ids: [failed.id, 'missing'] })
    expect(resp.count).toBe(1)
    expect(resp.skipped.map((s) => [s.id, s.reason])).toEqual([['missing', 'not found']])
    expect((await mockJobsClient.getJob({ id: failed.id })).job?.status).toBe('pending')
  })

  test('bulkDeleteJobs deletes and reports skips', async () => {
    const done = (await mockJobsClient.listJobs({ status: 'completed' })).jobs[0]
    const resp = await mockJobsClient.bulkDeleteJobs({ ids: [done.id, 'missing'] })
    expect(resp.count).toBe(1)
    expect(resp.skipped).toHaveLength(1)
    expect((await mockJobsClient.listJobs({ status: 'completed' })).jobs.some((j) => j.id === done.id)).toBe(false)
  })
})

// I3: the demo and the e2e must behave like the real server for bulk actions and the time window,
// or the Jobs page would look right only against the mock. Each test gets a fresh module under a
// frozen clock: the simulation never ticks, so every job keeps the status it was seeded with.
describe('mockJobsClient bulk and window', () => {
  type Client = typeof import('./mock-client').mockJobsClient
  async function fresh(): Promise<Client> {
    vi.resetModules()
    vi.useFakeTimers({ now: new Date('2026-12-04T12:00:00Z') })
    return (await import('./mock-client')).mockJobsClient
  }
  afterEach(() => vi.useRealTimers())

  async function everyJob(client: Client) {
    return (await client.listJobs({ limit: 100 })).jobs
  }

  test('bulk retry reports every id it did not apply, with the reason the status gives', async () => {
    const client = await fresh()
    const all = await everyJob(client)
    const parents = new Set(all.map((j) => j.parentJobId).filter(Boolean))
    const running = all.find((j) => j.status === 'running' && !j.parentJobId && !parents.has(j.id))!
    const failed = all.find((j) => j.status === 'failed' && !j.parentJobId && !parents.has(j.id))!
    expect(running).toBeDefined()
    expect(failed).toBeDefined()
    const resp = await client.bulkRetryJobs({ ids: [running.id, failed.id, 'does-not-exist'] })
    expect(resp.count).toBe(1)
    const reasons = Object.fromEntries(resp.skipped.map((s) => [s.id, s.reason]))
    expect(reasons[running.id]).toBe('cannot retry: status is running')
    expect(reasons['does-not-exist']).toBe('not found')
    expect(reasons[failed.id]).toBeUndefined()
  })

  test('bulk delete follows the real rule: no status guard, but never a workflow parent or a live parent\'s sub-job', async () => {
    const client = await fresh()
    const all = await everyJob(client)
    const parents = new Set(all.map((j) => j.parentJobId).filter(Boolean))
    const byId = new Map(all.map((j) => [j.id, j]))
    const running = all.find((j) => j.status === 'running' && !j.parentJobId && !parents.has(j.id))!
    const workflowParent = all.find((j) => parents.has(j.id))!
    const liveSub = all.find((j) => j.parentJobId && !['completed', 'failed', 'cancelled'].includes(byId.get(j.parentJobId)?.status ?? 'completed'))!
    const completed = all.find((j) => j.status === 'completed' && !j.parentJobId && !parents.has(j.id))!
    for (const j of [running, workflowParent, liveSub, completed]) expect(j).toBeDefined()

    const resp = await client.bulkDeleteJobs({ ids: [running.id, workflowParent.id, liveSub.id, completed.id, 'nope'] })
    const reasons = Object.fromEntries(resp.skipped.map((s) => [s.id, s.reason]))
    expect(resp.count).toBe(2) // the running one (the server does not guard status) and the completed one
    expect(reasons[running.id]).toBeUndefined()
    expect(reasons[completed.id]).toBeUndefined()
    expect(reasons[workflowParent.id]).toMatch(/^workflow parent/)
    expect(reasons[liveSub.id]).toMatch(/^fan-out sub-job of a non-terminal parent/)
    expect(reasons['nope']).toBe('not found')
    const left = new Set((await everyJob(client)).map((j) => j.id))
    expect(left.has(running.id)).toBe(false)
    expect(left.has(workflowParent.id)).toBe(true)
  })

  test('since is inclusive and until is inclusive, like the server (created_at >= and <=)', async () => {
    const client = await fresh()
    const all = await everyJob(client)
    const ms = (j: (typeof all)[number]) => j.createdAt!.toDate().getTime()
    const times = [...new Set(all.map(ms))].sort((a, b) => a - b)
    expect(times.length).toBeGreaterThan(3)
    const edge = times[Math.floor(times.length / 2)]
    const at = { toDate: () => new Date(edge) }
    const since = await client.listJobs({ limit: 100, since: at })
    const until = await client.listJobs({ limit: 100, until: at })
    expect(since.jobs.some((j) => ms(j) === edge)).toBe(true)
    expect(until.jobs.some((j) => ms(j) === edge)).toBe(true)
    expect(since.jobs.every((j) => ms(j) >= edge)).toBe(true)
    expect(until.jobs.every((j) => ms(j) <= edge)).toBe(true)
  })

  test('a window that falls between two created times splits the list exactly', async () => {
    const client = await fresh()
    const all = await everyJob(client)
    const ms = (j: (typeof all)[number]) => j.createdAt!.toDate().getTime()
    const times = [...new Set(all.map(ms))].sort((a, b) => a - b)
    const mid = Math.floor((times[Math.floor(times.length / 2)] + times[Math.floor(times.length / 2) - 1]) / 2)
    expect(times.includes(mid)).toBe(false)
    const cut = { toDate: () => new Date(mid) }
    const recent = await client.listJobs({ limit: 100, since: cut })
    const old = await client.listJobs({ limit: 100, until: cut })
    expect(Number(recent.total)).toBeGreaterThan(0)
    expect(Number(old.total)).toBeGreaterThan(0)
    expect(Number(recent.total) + Number(old.total)).toBe(Number(all.length))
  })
})
