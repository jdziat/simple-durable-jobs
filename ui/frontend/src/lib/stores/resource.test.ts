import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'
import { createDebounce, createResetDebounce, createResource } from './resource.svelte'

function deferred<T>() {
  let resolve!: (v: T) => void
  let reject!: (e: unknown) => void
  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

beforeEach(() => vi.useFakeTimers())
afterEach(() => vi.useRealTimers())

describe('createResource', () => {
  test('loading until the first answer, then data and lastUpdated', async () => {
    const r = createResource<number>({ fetcher: async () => 7, now: () => 1000 })
    expect(r.loading).toBe(true)
    await r.refresh()
    expect(r.data).toBe(7)
    expect(r.loading).toBe(false)
    expect(r.lastUpdated).toBe(1000)
    expect(r.error).toBeNull()
    r.dispose()
  })

  test('a failed first load is an error, not endless loading, and keeps no data', async () => {
    const r = createResource<number>({ fetcher: async () => { throw new Error('boom') } })
    await r.refresh()
    expect(r.error).toBe('boom')
    expect(r.loading).toBe(false)
    expect(r.data).toBeUndefined()
    r.dispose()
  })

  test('a failed refresh keeps last-good data and marks it stale', async () => {
    let fail = false
    const r = createResource<number>({ fetcher: async () => { if (fail) throw new Error('x'); return 1 } })
    await r.refresh()
    expect(r.stale).toBe(false)
    fail = true
    await r.refresh()
    expect(r.data).toBe(1)
    expect(r.error).toBe('x')
    expect(r.stale).toBe(true)
    r.dispose()
  })

  test('single-flight: a refresh mid-flight joins it, then runs exactly ONE follow-up however many join', async () => {
    const gates = [deferred<number>(), deferred<number>(), deferred<number>()]
    let n = 0
    const fetcher = vi.fn(() => gates[n++].promise)
    const r = createResource<number>({ fetcher })
    const a = r.refresh()
    expect(fetcher).toHaveBeenCalledTimes(1)
    // Three more asks while the first is in flight: they share it, none adds a request now.
    const b = r.refresh()
    const c = r.refresh()
    const d = r.refresh()
    expect(fetcher).toHaveBeenCalledTimes(1)
    gates[0].resolve(1)
    await vi.advanceTimersByTimeAsync(0)
    // ...but a single follow-up starts, because the first answer may predate them.
    expect(fetcher).toHaveBeenCalledTimes(2)
    gates[1].resolve(2)
    await Promise.all([a, b, c, d])
    expect(fetcher).toHaveBeenCalledTimes(2)
    expect(r.data).toBe(2)
    r.dispose()
  })

  test('a joiner that asks for settle gets the settle after the follow-up', async () => {
    const fetcher = vi.fn(async () => 1)
    const r = createResource<number>({ fetcher, settleAfterMs: 500 })
    const first = r.refresh()
    void r.refresh({ settle: true })
    await first
    await vi.advanceTimersByTimeAsync(0)
    expect(fetcher).toHaveBeenCalledTimes(2)
    await vi.advanceTimersByTimeAsync(500)
    expect(fetcher).toHaveBeenCalledTimes(3)
    r.dispose()
  })

  test('a restart discards the queued follow-up', async () => {
    const gates = [deferred<number>(), deferred<number>()]
    let n = 0
    const fetcher = vi.fn(() => gates[n++].promise)
    const r = createResource<number>({ fetcher })
    void r.refresh()
    void r.refresh()
    const restarted = r.refresh({ restart: true })
    gates[0].resolve(0)
    gates[1].resolve(1)
    await restarted
    await vi.advanceTimersByTimeAsync(0)
    expect(fetcher).toHaveBeenCalledTimes(2)
    r.dispose()
  })

  test('restart aborts the in-flight request and only the newest answer lands', async () => {
    const first = deferred<string>()
    const second = deferred<string>()
    const signals: AbortSignal[] = []
    const queue = [first, second]
    const r = createResource<string>({ fetcher: (signal) => { signals.push(signal); return queue.shift()!.promise } })
    const a = r.refresh()
    const b = r.refresh({ restart: true })
    expect(signals[0].aborted).toBe(true)
    // The slow, superseded answer arrives last and must be dropped.
    second.resolve('new')
    await b
    first.resolve('old')
    await a
    expect(r.data).toBe('new')
    expect(r.refreshing).toBe(false)
    r.dispose()
  })

  test('a superseded failure does not surface as an error', async () => {
    const first = deferred<string>()
    const second = deferred<string>()
    const queue = [first, second]
    const r = createResource<string>({ fetcher: () => queue.shift()!.promise })
    const a = r.refresh()
    const b = r.refresh({ restart: true })
    first.reject(new Error('aborted'))
    second.resolve('ok')
    await Promise.all([a, b])
    expect(r.error).toBeNull()
    expect(r.data).toBe('ok')
    r.dispose()
  })

  test('dispose aborts in flight, drops the late answer and clears every timer', async () => {
    const d = deferred<number>()
    let signal!: AbortSignal
    const r = createResource<number>({ fetcher: (s) => { signal = s; return d.promise }, intervalMs: 1000 })
    r.start()
    r.schedule(100)
    expect(r.activeTimers).toBeGreaterThan(0)
    r.dispose()
    expect(signal.aborted).toBe(true)
    expect(r.activeTimers).toBe(0)
    d.resolve(9)
    await vi.advanceTimersByTimeAsync(5000)
    expect(r.data).toBeUndefined()
    expect(r.activeTimers).toBe(0)
  })

  test('polls on the interval, re-reading it each cycle, and stop() clears the timer', async () => {
    let interval = 1000
    const fetcher = vi.fn(async () => 1)
    const r = createResource<number>({ fetcher, intervalMs: () => interval })
    r.start()
    await vi.advanceTimersByTimeAsync(0)
    expect(fetcher).toHaveBeenCalledTimes(1)
    await vi.advanceTimersByTimeAsync(1000)
    expect(fetcher).toHaveBeenCalledTimes(2)
    interval = 5000
    await vi.advanceTimersByTimeAsync(1000)
    expect(fetcher).toHaveBeenCalledTimes(3)
    await vi.advanceTimersByTimeAsync(4000)
    expect(fetcher).toHaveBeenCalledTimes(3)
    await vi.advanceTimersByTimeAsync(1000)
    expect(fetcher).toHaveBeenCalledTimes(4)
    r.stop()
    expect(r.activeTimers).toBe(0)
    await vi.advanceTimersByTimeAsync(20_000)
    expect(fetcher).toHaveBeenCalledTimes(4)
    r.dispose()
  })

  test('an interval of 0 means not polling now, and resumes when it turns positive', async () => {
    let interval = 0
    const fetcher = vi.fn(async () => 1)
    const r = createResource<number>({ fetcher, intervalMs: () => interval })
    r.start()
    await vi.advanceTimersByTimeAsync(5000)
    expect(fetcher).toHaveBeenCalledTimes(1)
    interval = 1000
    await vi.advanceTimersByTimeAsync(2500)
    expect(fetcher.mock.calls.length).toBeGreaterThanOrEqual(2)
    r.dispose()
  })

  test('schedule coalesces a burst into one refresh and never slides forever', async () => {
    const fetcher = vi.fn(async () => 1)
    const r = createResource<number>({ fetcher })
    r.start()
    await vi.advanceTimersByTimeAsync(0)
    fetcher.mockClear()
    for (let i = 0; i < 10; i++) {
      r.schedule(250)
      await vi.advanceTimersByTimeAsync(20)
    }
    await vi.advanceTimersByTimeAsync(300)
    expect(fetcher).toHaveBeenCalledTimes(1)
    r.dispose()
  })

  test('frozen skips automatic refreshes (poll and events) but not an explicit refresh', async () => {
    let frozen = true
    const fetcher = vi.fn(async () => 1)
    const r = createResource<number>({ fetcher, intervalMs: 1000, frozen: () => frozen })
    r.start()
    await vi.advanceTimersByTimeAsync(0)
    fetcher.mockClear()
    await vi.advanceTimersByTimeAsync(5000)
    r.schedule(10)
    await vi.advanceTimersByTimeAsync(100)
    expect(fetcher).not.toHaveBeenCalled()
    await r.refresh()
    expect(fetcher).toHaveBeenCalledTimes(1)
    frozen = false
    await vi.advanceTimersByTimeAsync(1500)
    expect(fetcher.mock.calls.length).toBeGreaterThanOrEqual(2)
    r.dispose()
  })

  test('stale reflects age against staleAfterMs', async () => {
    let t = 0
    const r = createResource<number>({ fetcher: async () => 1, staleAfterMs: 100, now: () => t })
    t = 10
    await r.refresh()
    expect(r.stale).toBe(false)
    t = 500
    expect(r.stale).toBe(true)
    r.dispose()
  })

  test('foreground refresh shows loading over existing data; background does not', async () => {
    const pendings = [deferred<number>(), deferred<number>()]
    const [first, second] = pendings
    let n = 0
    const r = createResource<number>({ fetcher: () => (n++ === 0 ? Promise.resolve(1) : pendings.shift()!.promise) })
    await r.refresh()
    const bg = r.refresh()
    expect(r.refreshing).toBe(true)
    expect(r.loading).toBe(false)
    const fg = r.refresh({ restart: true, foreground: true })
    expect(r.loading).toBe(true)
    first.resolve(99)
    second.resolve(2)
    await Promise.all([bg, fg])
    expect(r.loading).toBe(false)
    expect(r.data).toBe(2)
    r.dispose()
  })
})

describe('createDebounce', () => {
  test('fires once after the quiet period, and cancel() clears the handle', async () => {
    const fn = vi.fn()
    const d = createDebounce(fn, 100)
    d.call()
    d.call()
    expect(d.pending).toBe(true)
    await vi.advanceTimersByTimeAsync(99)
    expect(fn).not.toHaveBeenCalled()
    await vi.advanceTimersByTimeAsync(1)
    expect(fn).toHaveBeenCalledTimes(1)
    d.call()
    d.cancel()
    expect(d.pending).toBe(false)
    await vi.advanceTimersByTimeAsync(500)
    expect(fn).toHaveBeenCalledTimes(1)
  })
})

describe('settle refresh (server-cached data)', () => {
  test('a change-driven refresh is followed by exactly one settle refresh, and dispose clears it', async () => {
    const fetcher = vi.fn(async () => 1)
    const r = createResource<number>({ fetcher, settleAfterMs: 2000 })
    r.start()
    await vi.advanceTimersByTimeAsync(0)
    fetcher.mockClear()
    r.schedule(100)
    await vi.advanceTimersByTimeAsync(100)
    expect(fetcher).toHaveBeenCalledTimes(1)
    expect(r.activeTimers).toBeGreaterThan(0)
    await vi.advanceTimersByTimeAsync(2000)
    expect(fetcher).toHaveBeenCalledTimes(2)
    await vi.advanceTimersByTimeAsync(10_000)
    expect(fetcher).toHaveBeenCalledTimes(2)
    r.schedule(100)
    await vi.advanceTimersByTimeAsync(100)
    r.dispose()
    expect(r.activeTimers).toBe(0)
  })

  test('a plain poll or refresh does not settle', async () => {
    const fetcher = vi.fn(async () => 1)
    const r = createResource<number>({ fetcher, settleAfterMs: 500 })
    await r.refresh()
    await vi.advanceTimersByTimeAsync(2000)
    expect(fetcher).toHaveBeenCalledTimes(1)
    await r.refresh({ settle: true })
    await vi.advanceTimersByTimeAsync(600)
    expect(fetcher).toHaveBeenCalledTimes(3)
    r.dispose()
  })
})

describe('settle honours frozen (F5)', () => {
  test('a frozen list is not refreshed by the settle timer', async () => {
    let frozen = false
    const fetcher = vi.fn(async () => 1)
    const r = createResource<number>({ fetcher, settleAfterMs: 500, frozen: () => frozen })
    r.start()
    await vi.advanceTimersByTimeAsync(0)
    fetcher.mockClear()
    r.schedule(10)
    await vi.advanceTimersByTimeAsync(10)
    expect(fetcher).toHaveBeenCalledTimes(1)
    frozen = true
    await vi.advanceTimersByTimeAsync(2000)
    expect(fetcher).toHaveBeenCalledTimes(1)
    r.dispose()
  })
})

describe('interval derived from the resource own data (N1)', () => {
  test('polling starts when data flips to running and stops when it flips back', async () => {
    let status = 'pending'
    // eslint-style handle: the interval reads the resource's own data, like JobDetail.
    const holder: { r?: ReturnType<typeof createResource<string>> } = {}
    const fetcher = vi.fn(async () => status)
    holder.r = createResource<string>({ fetcher, intervalMs: () => (holder.r?.data === 'running' ? 1000 : 0) })
    holder.r.start()
    await vi.advanceTimersByTimeAsync(5000)
    expect(fetcher).toHaveBeenCalledTimes(1) // pending: no polling
    status = 'running'
    await holder.r.refresh() // e.g. a live event or a manual action
    fetcher.mockClear()
    await vi.advanceTimersByTimeAsync(3500)
    expect(fetcher.mock.calls.length).toBeGreaterThanOrEqual(3) // now polling
    status = 'completed'
    await vi.advanceTimersByTimeAsync(1100)
    fetcher.mockClear()
    await vi.advanceTimersByTimeAsync(5000)
    expect(fetcher).not.toHaveBeenCalled() // stopped on completion
    holder.r.dispose()
  })
})

describe('createResetDebounce (N3)', () => {
  test('a reset asked for earlier in the burst survives a later call that did not ask', async () => {
    const fn = vi.fn()
    const d = createResetDebounce(fn, 250)
    d.call(true) // filter edit
    await vi.advanceTimersByTimeAsync(100)
    d.call(false) // e.g. a page-only change inside the window
    await vi.advanceTimersByTimeAsync(250)
    expect(fn).toHaveBeenCalledTimes(1)
    expect(fn).toHaveBeenLastCalledWith(true)
    // The flag clears once fired.
    d.call(false)
    await vi.advanceTimersByTimeAsync(250)
    expect(fn).toHaveBeenLastCalledWith(false)
  })

  test('cancel clears the timer and the pending flag', async () => {
    const fn = vi.fn()
    const d = createResetDebounce(fn, 250)
    d.call(true)
    d.cancel()
    expect(d.pending).toBe(false)
    d.call(false)
    await vi.advanceTimersByTimeAsync(250)
    expect(fn).toHaveBeenCalledTimes(1)
    expect(fn).toHaveBeenLastCalledWith(false)
  })
})

describe('visibility-aware polling (CTO N2)', () => {
  function stubDocument() {
    const listeners = new Map<string, () => void>()
    const doc = {
      hidden: false,
      addEventListener: (n: string, f: () => void) => listeners.set(n, f),
      removeEventListener: (n: string) => listeners.delete(n),
    }
    vi.stubGlobal('document', doc)
    return { doc, listeners }
  }
  afterEach(() => vi.unstubAllGlobals())

  test('a hidden tab backs off to the hidden interval; showing it refreshes at once and resumes the fast poll', async () => {
    const { doc, listeners } = stubDocument()
    const fetcher = vi.fn(async () => 1)
    const r = createResource<number>({ fetcher, intervalMs: 5000, hiddenPollMs: 60_000 })
    r.start()
    await vi.advanceTimersByTimeAsync(0)
    expect(fetcher).toHaveBeenCalledTimes(1)

    doc.hidden = true
    listeners.get('visibilitychange')!()
    await vi.advanceTimersByTimeAsync(59_000)
    expect(fetcher).toHaveBeenCalledTimes(1) // no 5s polling while hidden
    await vi.advanceTimersByTimeAsync(1000)
    expect(fetcher).toHaveBeenCalledTimes(2) // one slow poll

    doc.hidden = false
    listeners.get('visibilitychange')!()
    await vi.advanceTimersByTimeAsync(0)
    expect(fetcher).toHaveBeenCalledTimes(3) // refreshed on show
    await vi.advanceTimersByTimeAsync(5000)
    expect(fetcher).toHaveBeenCalledTimes(4) // fast poll is back
    r.dispose()
    expect(listeners.size).toBe(0)
  })

  test('showing a tab does not refresh a frozen list', async () => {
    const { doc, listeners } = stubDocument()
    const fetcher = vi.fn(async () => 1)
    const r = createResource<number>({ fetcher, intervalMs: 5000, frozen: () => true })
    r.start()
    await vi.advanceTimersByTimeAsync(0)
    fetcher.mockClear()
    doc.hidden = true
    listeners.get('visibilitychange')!()
    doc.hidden = false
    listeners.get('visibilitychange')!()
    await vi.advanceTimersByTimeAsync(0)
    expect(fetcher).not.toHaveBeenCalled()
    r.dispose()
  })

  test('stop() and dispose() remove the listener', () => {
    const { listeners } = stubDocument()
    const a = createResource<number>({ fetcher: async () => 1 })
    a.start()
    expect(listeners.size).toBe(1)
    a.stop()
    expect(listeners.size).toBe(0)
    const b = createResource<number>({ fetcher: async () => 1 })
    b.start()
    b.dispose()
    expect(listeners.size).toBe(0)
  })
})
