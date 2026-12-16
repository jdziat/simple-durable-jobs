import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'
import { SERVER_HEARTBEAT_MS, backoffDelay, bindLiveTo, createLiveConnection, jobEventMatchesQueue, LIVENESS_MS, normalizeEvent, PAUSED_STORAGE_KEY, type LiveEvent, type WireEvent } from './liveConnection.svelte'

beforeEach(() => vi.useFakeTimers())
afterEach(() => vi.useRealTimers())

function memoryStorage(initial: Record<string, string> = {}) {
  const map = new Map(Object.entries(initial))
  return { getItem: (k: string) => map.get(k) ?? null, setItem: (k: string, v: string) => void map.set(k, v), map }
}

/** A controllable stream: push events, end it, or fail it; honours abort. */
function fakeStream() {
  const opens: { signal: AbortSignal; push: (e: WireEvent) => void; end: () => void; fail: (e: unknown) => void }[] = []
  const watch = (signal: AbortSignal): AsyncIterable<WireEvent> => ({
    [Symbol.asyncIterator]() {
      const queue: WireEvent[] = []
      let wake: (() => void) | null = null
      let done = false
      let failure: unknown = null
      const handle = {
        signal,
        push: (e: WireEvent) => { queue.push(e); wake?.() },
        end: () => { done = true; wake?.() },
        fail: (e: unknown) => { failure = e; done = true; wake?.() },
      }
      opens.push(handle)
      signal.addEventListener('abort', () => { done = true; wake?.() })
      return {
        async next() {
          for (;;) {
            if (queue.length) return { value: queue.shift()!, done: false }
            if (failure) throw failure
            if (done) return { value: undefined, done: true }
            await new Promise<void>((r) => { wake = r })
            wake = null
          }
        },
      }
    },
  })
  return { watch, opens }
}

describe('backoffDelay', () => {
  test('doubles up to the cap and jitters within +-25%', () => {
    expect(backoffDelay(0, 1000, 30000, () => 0.5)).toBe(1000)
    expect(backoffDelay(2, 1000, 30000, () => 0.5)).toBe(4000)
    expect(backoffDelay(10, 1000, 30000, () => 0.5)).toBe(30000)
    expect(backoffDelay(10, 1000, 30000, () => 0)).toBe(22500)
    expect(backoffDelay(10, 1000, 30000, () => 1)).toBe(37500)
  })
})

describe('normalizeEvent', () => {
  test('prefers the job over the event-level fields', () => {
    expect(normalizeEvent({ type: 'job.failed', job: { id: 'j', queue: 'q' }, queue: 'x', jobId: 'y' })).toEqual({ type: 'job.failed', queue: 'q', jobId: 'j' })
    expect(normalizeEvent({ type: 'queue.paused', queue: 'emails' })).toEqual({ type: 'queue.paused', queue: 'emails', jobId: '' })
  })
})

describe('createLiveConnection', () => {
  test('connects once however many callers start it, and goes live after the grace with no error', async () => {
    const s = fakeStream()
    const c = createLiveConnection({ watch: s.watch, storage: null, graceMs: 1000 })
    c.start()
    c.start()
    expect(s.opens).toHaveLength(1)
    expect(c.connection).toBe('reconnecting')
    await vi.advanceTimersByTimeAsync(1000)
    expect(c.connection).toBe('live')
    c.stop()
    expect(s.opens[0].signal.aborted).toBe(false)
    c.stop()
    expect(s.opens[0].signal.aborted).toBe(true)
    expect(c.activeTimers).toBe(0)
  })

  test('the first event makes it live immediately and is delivered', async () => {
    const s = fakeStream()
    const c = createLiveConnection({ watch: s.watch, storage: null })
    const got: string[] = []
    c.subscribe((e) => got.push(`${e.type}:${e.jobId}`))
    c.start()
    s.opens[0].push({ type: 'job.completed', job: { id: 'a', queue: 'q' } })
    await vi.advanceTimersByTimeAsync(0)
    expect(c.connection).toBe('live')
    expect(got).toEqual(['job.completed:a'])
    c.stop()
  })

  test('a failing stream reconnects with backoff, then reports polling, never live', async () => {
    const s = fakeStream()
    const c = createLiveConnection({ watch: s.watch, storage: null, random: () => 0.5, graceMs: 1500, pollingAfterFailures: 2 })
    c.start()
    s.opens[0].fail(new Error('network'))
    await vi.advanceTimersByTimeAsync(0)
    expect(c.connection).toBe('reconnecting')
    expect(s.opens).toHaveLength(1)
    await vi.advanceTimersByTimeAsync(1000)
    expect(s.opens).toHaveLength(2)
    s.opens[1].fail(new Error('network'))
    await vi.advanceTimersByTimeAsync(0)
    expect(c.connection).toBe('polling')
    // second delay is 2s (doubled)
    await vi.advanceTimersByTimeAsync(1999)
    expect(s.opens).toHaveLength(2)
    await vi.advanceTimersByTimeAsync(1)
    expect(s.opens).toHaveLength(3)
    c.stop()
    expect(c.activeTimers).toBe(0)
  })

  test('a server rejection (stream cap) goes straight to polling and retries slowly', async () => {
    const s = fakeStream()
    const c = createLiveConnection({ watch: s.watch, storage: null, isRejection: () => true, rejectedRetryMs: 60_000 })
    c.start()
    s.opens[0].fail(new Error('too many active watch streams'))
    await vi.advanceTimersByTimeAsync(0)
    expect(c.connection).toBe('polling')
    await vi.advanceTimersByTimeAsync(59_000)
    expect(s.opens).toHaveLength(1)
    await vi.advanceTimersByTimeAsync(1000)
    expect(s.opens).toHaveLength(2)
    c.stop()
  })

  test('a stream that ends cleanly is retried, not treated as live forever', async () => {
    const s = fakeStream()
    const c = createLiveConnection({ watch: s.watch, storage: null, random: () => 0.5 })
    c.start()
    s.opens[0].end()
    await vi.advanceTimersByTimeAsync(0)
    expect(c.connection).toBe('reconnecting')
    await vi.advanceTimersByTimeAsync(1000)
    expect(s.opens).toHaveLength(2)
    c.stop()
  })

  test('pagehide closes the stream and clears timers; pageshow reconnects and resyncs', async () => {
    const s = fakeStream()
    const listeners = new Map<string, () => void>()
    vi.stubGlobal('window', {
      addEventListener: (n: string, f: () => void) => listeners.set(n, f),
      removeEventListener: (n: string) => listeners.delete(n),
    })
    try {
      const c = createLiveConnection({ watch: s.watch, storage: null })
      const types: string[] = []
      c.subscribe((e) => types.push(e.type))
      c.start()
      expect([...listeners.keys()].sort()).toEqual(['pagehide', 'pageshow'])
      listeners.get('pagehide')!()
      expect(s.opens[0].signal.aborted).toBe(true)
      expect(c.activeTimers).toBe(0)
      listeners.get('pageshow')!()
      expect(s.opens).toHaveLength(2)
      expect(types).toEqual(['resync'])
      c.stop()
      expect(listeners.size).toBe(0)
    } finally {
      vi.unstubAllGlobals()
    }
  })

  test('paused: events are dropped, state persists, and resume sends a resync', async () => {
    const s = fakeStream()
    const storage = memoryStorage()
    const c = createLiveConnection({ watch: s.watch, storage })
    const types: string[] = []
    c.subscribe((e) => types.push(e.type))
    c.start()
    c.setPaused(true)
    expect(c.mode).toBe('paused')
    expect(storage.map.get(PAUSED_STORAGE_KEY)).toBe('1')
    s.opens[0].push({ type: 'job.completed', job: { id: 'a', queue: 'q' } })
    await vi.advanceTimersByTimeAsync(0)
    expect(types).toEqual([])
    c.togglePaused()
    expect(c.mode).toBe('live')
    expect(types).toEqual(['resync'])
    expect(storage.map.get(PAUSED_STORAGE_KEY)).toBe('0')
    c.stop()
  })

  test('a stored pause is cleared on load, reported once, and a broken storage is tolerated', () => {
    const s = fakeStream()
    const storage = memoryStorage({ [PAUSED_STORAGE_KEY]: '1' })
    const c = createLiveConnection({ watch: s.watch, storage })
    // Never silently frozen after a reload.
    expect(c.paused).toBe(false)
    expect(c.mode).not.toBe('paused')
    expect(c.consumeResumedNotice()).toBe(true)
    expect(c.consumeResumedNotice()).toBe(false)
    expect(storage.map.get(PAUSED_STORAGE_KEY)).toBe('0')
    // No stored pause, no notice.
    expect(createLiveConnection({ watch: s.watch, storage: memoryStorage() }).consumeResumedNotice()).toBe(false)
    const broken = { getItem: () => { throw new Error('blocked') }, setItem: () => { throw new Error('blocked') } }
    const b = createLiveConnection({ watch: s.watch, storage: broken })
    expect(b.paused).toBe(false)
    expect(() => b.setPaused(true)).not.toThrow()
    expect(b.pausedAt).toBeGreaterThan(0)
    b.setPaused(false)
    expect(b.pausedAt).toBe(0)
  })

  test('a throwing subscriber does not stop the others or the stream', async () => {
    const s = fakeStream()
    const c = createLiveConnection({ watch: s.watch, storage: null })
    const got: string[] = []
    c.subscribe(() => { throw new Error('bad') })
    const off = c.subscribe((e) => got.push(e.type))
    c.start()
    s.opens[0].push({ type: 'job.started' })
    s.opens[0].push({ type: 'job.completed' })
    await vi.advanceTimersByTimeAsync(0)
    expect(got).toEqual(['job.started', 'job.completed'])
    off()
    expect(c.handlerCount).toBe(1)
    c.stop()
  })

  test('safety poll relaxes only while live', async () => {
    const s = fakeStream()
    const c = createLiveConnection({ watch: s.watch, storage: null })
    c.start()
    expect(c.pollIntervalMs(5000)).toBe(5000)
    s.opens[0].push({ type: 'job.started' })
    await vi.advanceTimersByTimeAsync(0)
    expect(c.pollIntervalMs(5000)).toBe(15_000)
    c.stop()
  })

  test('F2: a hidden tab releases its stream, a visible one reopens it and resyncs', async () => {
    const s = fakeStream()
    const winListeners = new Map<string, () => void>()
    const docListeners = new Map<string, () => void>()
    const doc = {
      hidden: false,
      addEventListener: (n: string, f: () => void) => docListeners.set(n, f),
      removeEventListener: (n: string) => docListeners.delete(n),
    }
    vi.stubGlobal('window', { addEventListener: (n: string, f: () => void) => winListeners.set(n, f), removeEventListener: (n: string) => winListeners.delete(n) })
    vi.stubGlobal('document', doc)
    try {
      const c = createLiveConnection({ watch: s.watch, storage: null })
      const types: string[] = []
      c.subscribe((e) => types.push(e.type))
      c.start()
      expect(docListeners.has('visibilitychange')).toBe(true)
      expect(s.opens).toHaveLength(1)
      doc.hidden = true
      docListeners.get('visibilitychange')!()
      expect(s.opens[0].signal.aborted).toBe(true)
      expect(c.activeTimers).toBe(0)
      expect(c.connection).toBe('polling')
      // Still hidden: a stray pageshow must not reopen.
      winListeners.get('pageshow')!()
      expect(s.opens).toHaveLength(1)
      doc.hidden = false
      docListeners.get('visibilitychange')!()
      expect(s.opens).toHaveLength(2)
      expect(types).toEqual(['resync'])
      c.stop()
      expect(docListeners.size).toBe(0)
    } finally {
      vi.unstubAllGlobals()
    }
  })

  test('F2: starting while hidden does not open a stream', () => {
    const s = fakeStream()
    vi.stubGlobal('window', { addEventListener: () => {}, removeEventListener: () => {} })
    vi.stubGlobal('document', { hidden: true, addEventListener: () => {}, removeEventListener: () => {} })
    try {
      const c = createLiveConnection({ watch: s.watch, storage: null })
      c.start()
      expect(s.opens).toHaveLength(0)
      c.stop()
    } finally {
      vi.unstubAllGlobals()
    }
  })

  test('F3: an OLDER server (no heartbeats) degrades as before: live after the grace, Polling after the quiet period; an event restores it', async () => {
    const s = fakeStream()
    const c = createLiveConnection({ watch: s.watch, storage: null, graceMs: 1000 })
    c.start()
    await vi.advanceTimersByTimeAsync(1000)
    expect(c.connection).toBe('live')
    await vi.advanceTimersByTimeAsync(LIVENESS_MS - 1000)
    expect(c.connection).toBe('live')
    await vi.advanceTimersByTimeAsync(1100)
    expect(c.connection).toBe('polling')
    expect(c.pollIntervalMs(5000)).toBe(5000)
    // The stream stayed open; the next event is real evidence.
    s.opens[0].push({ type: 'job.started' })
    await vi.advanceTimersByTimeAsync(0)
    expect(c.connection).toBe('live')
    c.stop()
    expect(c.activeTimers).toBe(0)
  })

  test('F3: every event renews the liveness window', async () => {
    const s = fakeStream()
    const c = createLiveConnection({ watch: s.watch, storage: null, graceMs: 1000 })
    c.start()
    for (let i = 0; i < 5; i++) {
      s.opens[0].push({ type: 'job.started' })
      await vi.advanceTimersByTimeAsync(20_000)
      expect(c.connection).toBe('live')
    }
    c.stop()
  })

  test('F4: a stream that gets an event and then ends at once backs off exponentially, not in a loop', async () => {
    const s = fakeStream()
    const c = createLiveConnection({ watch: s.watch, storage: null, random: () => 0.5, minDwellMs: 10_000 })
    c.start()
    const starts: number[] = []
    let t = 0
    for (let i = 0; i < 4; i++) {
      starts.push(t)
      const open = s.opens[s.opens.length - 1]
      open.push({ type: 'job.started' })
      await vi.advanceTimersByTimeAsync(0)
      open.end()
      await vi.advanceTimersByTimeAsync(0)
      // next attempt after 1s, 2s, 4s, 8s
      const wait = 1000 * 2 ** i
      await vi.advanceTimersByTimeAsync(wait - 1)
      expect(s.opens).toHaveLength(i + 1)
      await vi.advanceTimersByTimeAsync(1)
      expect(s.opens).toHaveLength(i + 2)
      t += wait
    }
    c.stop()
  })

  test('F4: a stream that stayed open past the dwell is forgiven', async () => {
    const s = fakeStream()
    const c = createLiveConnection({ watch: s.watch, storage: null, random: () => 0.5, minDwellMs: 5000, liveSafetyMs: 60_000, livenessMs: 600_000 })
    c.start()
    s.opens[0].end()
    await vi.advanceTimersByTimeAsync(1000)
    expect(s.opens).toHaveLength(2)
    await vi.advanceTimersByTimeAsync(6000)
    s.opens[1].end()
    await vi.advanceTimersByTimeAsync(0)
    // failures reset by the long-lived stream: back to the base delay, not 2s.
    await vi.advanceTimersByTimeAsync(1000)
    expect(s.opens).toHaveLength(3)
    c.stop()
  })

  test('heartbeat: the first heartbeat makes it live at once (no grace guess) and is never delivered to subscribers', async () => {
    const s = fakeStream()
    const c = createLiveConnection({ watch: s.watch, storage: null, graceMs: 60_000 })
    const got: LiveEvent[] = []
    c.subscribe((e) => got.push(e))
    c.start()
    expect(c.connection).toBe('reconnecting')
    s.opens[0].push({ type: 'heartbeat' })
    await vi.advanceTimersByTimeAsync(0)
    expect(c.connection).toBe('live')
    s.opens[0].push({ type: 'heartbeat' })
    s.opens[0].push({ type: 'job.completed', job: { id: 'a', queue: 'q' } })
    s.opens[0].push({ type: 'heartbeat' })
    await vi.advanceTimersByTimeAsync(0)
    // Only the real event reaches subscribers: a heartbeat can never refresh a resource or fill a list.
    expect(got.map((e) => e.type)).toEqual(['job.completed'])
    c.stop()
  })

  test('heartbeat: a healthy IDLE stream stays live indefinitely', async () => {
    const s = fakeStream()
    const c = createLiveConnection({ watch: s.watch, storage: null })
    c.start()
    s.opens[0].push({ type: 'heartbeat' })
    await vi.advanceTimersByTimeAsync(0)
    for (let i = 0; i < 60; i++) { // 10 minutes of nothing but heartbeats
      await vi.advanceTimersByTimeAsync(10_000)
      s.opens[0].push({ type: 'heartbeat' })
      await vi.advanceTimersByTimeAsync(0)
      expect(c.connection, `after ${(i + 1) * 10}s`).toBe('live')
    }
    c.stop()
  })

  test('heartbeat: when the heartbeats stop, live is dropped within the liveness window', async () => {
    const s = fakeStream()
    const c = createLiveConnection({ watch: s.watch, storage: null })
    c.start()
    s.opens[0].push({ type: 'heartbeat' })
    await vi.advanceTimersByTimeAsync(0)
    expect(c.connection).toBe('live')
    await vi.advanceTimersByTimeAsync(LIVENESS_MS - 100)
    expect(c.connection).toBe('live')
    await vi.advanceTimersByTimeAsync(200)
    expect(c.connection).toBe('polling')
    s.opens[0].push({ type: 'heartbeat' })
    await vi.advanceTimersByTimeAsync(0)
    expect(c.connection).toBe('live')
    c.stop()
  })

  test('N1: a same-tick hide then show leaves the NEW stream its grace timer, so it still reaches live', async () => {
    const s = fakeStream()
    const winListeners = new Map<string, () => void>()
    const docListeners = new Map<string, () => void>()
    const doc = {
      hidden: false,
      addEventListener: (n: string, f: () => void) => docListeners.set(n, f),
      removeEventListener: (n: string) => docListeners.delete(n),
    }
    vi.stubGlobal('window', { addEventListener: (n: string, f: () => void) => winListeners.set(n, f), removeEventListener: (n: string) => winListeners.delete(n) })
    vi.stubGlobal('document', doc)
    try {
      const c = createLiveConnection({ watch: s.watch, storage: null, graceMs: 1500 })
      c.start()
      // Same tick: hidden then visible, before the first stream's iterator has unwound.
      doc.hidden = true
      docListeners.get('visibilitychange')!()
      doc.hidden = false
      docListeners.get('visibilitychange')!()
      expect(s.opens).toHaveLength(2)
      await vi.advanceTimersByTimeAsync(1500)
      // A quiet system: no event, no heartbeat. Only the grace timer can make it live.
      expect(c.connection).toBe('live')
      c.stop()
    } finally {
      vi.unstubAllGlobals()
    }
  })
})

describe('bindLiveTo and the Jobs queue predicate', () => {
  function resourceSpy() {
    const calls: number[] = []
    return { calls, schedule: (d?: number) => void calls.push(d ?? 0) }
  }

  test('(d) a binding that matches nothing ignores job events but still resyncs', async () => {
    const s = fakeStream()
    const c = createLiveConnection({ watch: s.watch, storage: null })
    const r = resourceSpy()
    const off = bindLiveTo(c, r, () => false)
    c.start()
    for (let i = 0; i < 5; i++) s.opens[0].push({ type: 'job.completed', job: { id: String(i), queue: 'q' } })
    await vi.advanceTimersByTimeAsync(0)
    expect(r.calls).toEqual([]) // a busy queue must not cause a request storm
    c.setPaused(true)
    c.setPaused(false) // resume emits resync
    expect(r.calls).toHaveLength(1)
    off()
    c.stop()
  })

  test('(c) the Jobs predicate reads the CURRENT filter on every event, not the one at mount', () => {
    let filter = ''
    const read = () => filter
    const ev = (queue: string): LiveEvent => ({ type: 'job.started', queue, jobId: 'j' })
    expect(jobEventMatchesQueue(ev('emails'), read)).toBe(true) // no filter: everything
    filter = 'default'
    expect(jobEventMatchesQueue(ev('emails'), read)).toBe(false)
    expect(jobEventMatchesQueue(ev('default'), read)).toBe(true)
    expect(jobEventMatchesQueue(ev(''), read)).toBe(true) // unknown queue: refresh to be safe
    filter = 'emails'
    expect(jobEventMatchesQueue(ev('emails'), read)).toBe(true)
    expect(jobEventMatchesQueue({ type: 'queue.paused', queue: 'emails', jobId: '' }, read)).toBe(false)
  })
})

describe('liveness window is pinned to the server heartbeat', () => {
  test('SERVER_HEARTBEAT_MS mirrors the Go watchHeartbeatInterval (10s) and the window is 25s', () => {
    // If this fails after editing ui/service.go watchHeartbeatInterval, update SERVER_HEARTBEAT_MS too.
    expect(SERVER_HEARTBEAT_MS).toBe(10_000)
    expect(LIVENESS_MS).toBe(25_000)
    expect(LIVENESS_MS).toBeGreaterThanOrEqual(2 * SERVER_HEARTBEAT_MS)
  })
})
