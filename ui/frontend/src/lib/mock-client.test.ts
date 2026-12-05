import { describe, expect, test, vi } from 'vitest'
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
