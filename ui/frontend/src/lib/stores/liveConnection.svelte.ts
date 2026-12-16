// The WatchEvents connection: one per tab, shared by every route.
//
// Honesty rules this file enforces:
//  - 'live' means the stream is open and the server has not rejected it. The Go
//    handler does not flush response headers until its first event, so an idle
//    stream cannot be told apart from a healthy one; we call it live after a
//    short grace with no error, or immediately on the first event. A rejection
//    (resource-exhausted when the 50-stream cap is hit, unimplemented, a network
//    error) arrives at once and never reaches 'live'.
//  - 'polling' means the stream is not usable and routes are on their 5s poll.
//  - events are only a hint to refresh the affected resource; they never patch
//    state, and the safety poll keeps running underneath, so a dropped event
//    (the server's delivery is best-effort) cannot leave a view wrong for long.
//  - while paused, events are dropped and nothing refreshes by itself; on
//    resume every subscriber gets a 'resync' so the frozen view catches up.
//    Pause is per page load: a stored pause is cleared on load and the app says
//    so once (consumeResumedNotice), so a reload never leaves lists frozen silently.
//  - 'live' is bounded. The server sends a "heartbeat" Event on open (which also
//    flushes its headers) and every 10s, so a healthy idle stream is told apart
//    from a dead one or a buffering proxy: with no message of any kind (event OR
//    heartbeat) for LIVENESS_MS the mode drops to 'polling' (the stream stays
//    open; the next message restores 'live'). A heartbeat is liveness evidence
//    ONLY: it is never emitted to subscribers, so it can never trigger a refresh
//    or reach an event list or toast. An older server that sends no heartbeats
//    degrades exactly as before: live after the grace, Polling after the quiet
//    period. Polls that succeed do not count as evidence: they prove the
//    network, not the stream.
//  - a stream that ends, even cleanly, counts as a failure unless it lived past
//    the minimum dwell, so a server that closes streams at once is backed off
//    exponentially instead of looped on.
//  - hidden tabs release their stream slot (the server allows 50) and reopen,
//    with a resync, when visible again.

export type LiveConnection = 'live' | 'reconnecting' | 'polling'
export type LiveMode = LiveConnection | 'paused'

export interface LiveEvent {
  /** Server event type ("job.completed", "queue.paused"), or 'resync'. */
  type: string
  queue: string
  jobId: string
}

/** The subset of a proto Event the connection reads. */
export interface WireEvent {
  type?: string
  queue?: string
  jobId?: string
  job?: { id?: string; queue?: string }
}

export interface LiveConnectionOptions {
  /** Open the stream. Must end (throw or return) when `signal` aborts. */
  watch: (signal: AbortSignal) => AsyncIterable<WireEvent>
  /** ConnectError code names that mean "do not hammer: the server said no". */
  isRejection?: (error: unknown) => boolean
  storage?: Pick<Storage, 'getItem' | 'setItem'> | null
  random?: () => number
  /** ms with no error after which an event-less stream is called live. */
  graceMs?: number
  /** Failures in a row before the indicator says polling instead of reconnecting. */
  pollingAfterFailures?: number
  baseDelayMs?: number
  maxDelayMs?: number
  /** Retry delay after the server rejected the stream (cap hit). */
  rejectedRetryMs?: number
  /** Route safety-poll interval while live. */
  liveSafetyMs?: number
  /** No message (event or heartbeat) for this long and 'live' is dropped. */
  livenessMs?: number
  /** A stream must stay open this long before its end is forgiven. */
  minDwellMs?: number
}

/** Upper bound on a route's safety poll while the stream is live. */
export const LIVE_SAFETY_POLL_MS = 15_000

/** The server's heartbeat cadence (ui/service.go watchHeartbeatInterval). */
export const SERVER_HEARTBEAT_MS = 10_000
/** Silence tolerated while live: 2.5 heartbeats, so one late or lost beat is not a verdict. */
export const LIVENESS_MS = SERVER_HEARTBEAT_MS * 2.5

export const HEARTBEAT_EVENT_TYPE = 'heartbeat'

export const PAUSED_STORAGE_KEY = 'blackbox-live-paused'

type Handler = (event: LiveEvent) => void

/** Capped exponential backoff with +-25% jitter. Exported for tests. */
export function backoffDelay(attempt: number, base: number, max: number, random: () => number): number {
  const exp = Math.min(max, base * 2 ** Math.max(0, attempt))
  return Math.round(exp * (0.75 + random() * 0.5))
}

export function normalizeEvent(ev: WireEvent): LiveEvent {
  return {
    type: ev.type ?? '',
    queue: ev.job?.queue || ev.queue || '',
    jobId: ev.job?.id || ev.jobId || '',
  }
}

export function createLiveConnection(options: LiveConnectionOptions) {
  const random = options.random ?? Math.random
  const graceMs = options.graceMs ?? 1500
  const pollingAfter = options.pollingAfterFailures ?? 2
  const baseDelay = options.baseDelayMs ?? 1000
  const maxDelay = options.maxDelayMs ?? 30_000
  const rejectedRetry = options.rejectedRetryMs ?? 60_000
  const liveSafety = options.liveSafetyMs ?? LIVE_SAFETY_POLL_MS
  const liveness = options.livenessMs ?? LIVENESS_MS
  const minDwell = options.minDwellMs ?? 10_000
  const storage = options.storage === undefined ? safeLocalStorage() : options.storage

  let connection = $state<LiveConnection>('reconnecting')
  // A stored pause is not restored (see header); remember that there was one.
  const hadStoredPause = readPaused()
  let paused = $state(false)
  let pausedAt = $state(0)
  let resumedNoticePending = hadStoredPause

  const handlers = new Set<Handler>()
  let consumers = 0
  let controller: AbortController | null = null
  let retryTimer: ReturnType<typeof setTimeout> | null = null
  let graceTimer: ReturnType<typeof setTimeout> | null = null
  let livenessTimer: ReturnType<typeof setTimeout> | null = null
  let failures = 0
  let running = false
  let listening = false

  function safeLocalStorage(): Storage | null {
    try {
      return typeof localStorage === 'undefined' ? null : localStorage
    } catch {
      return null
    }
  }

  function readPaused(): boolean {
    try {
      return storage?.getItem(PAUSED_STORAGE_KEY) === '1'
    } catch {
      return false
    }
  }

  function emit(event: LiveEvent) {
    for (const handler of [...handlers]) {
      try {
        handler(event)
      } catch {
        // One broken subscriber must not take the stream down.
      }
    }
  }

  function clearTimers() {
    if (retryTimer !== null) clearTimeout(retryTimer)
    if (graceTimer !== null) clearTimeout(graceTimer)
    if (livenessTimer !== null) clearTimeout(livenessTimer)
    retryTimer = null
    graceTimer = null
    livenessTimer = null
  }

  // Evidence the stream works: an event, or the grace passing without an error.
  // Without a fresh one for LIVENESS_MS, stop claiming 'live'.
  function armLiveness(ctl: AbortController) {
    if (livenessTimer !== null) clearTimeout(livenessTimer)
    livenessTimer = setTimeout(() => {
      livenessTimer = null
      if (running && controller === ctl && !ctl.signal.aborted && connection === 'live') connection = 'polling'
    }, liveness)
  }

  function markFailure(rejected: boolean) {
    failures += 1
    connection = rejected || failures >= pollingAfter ? 'polling' : 'reconnecting'
  }

  async function open() {
    if (!running) return
    const ctl = new AbortController()
    controller = ctl
    const openedAt = Date.now()
    let rejected = false
    graceTimer = setTimeout(() => {
      graceTimer = null
      // Only the guess for a server that sends nothing: a message that already made
      // the stream live has its own liveness window, which this must not restart.
      if (running && controller === ctl && !ctl.signal.aborted && connection !== 'live') {
        connection = 'live'
        armLiveness(ctl)
      }
    }, graceMs)
    try {
      for await (const wire of options.watch(ctl.signal)) {
        if (ctl.signal.aborted) break
        connection = 'live'
        armLiveness(ctl)
        // A heartbeat only proves the stream is alive. It is never a job or queue
        // event, so it never reaches a subscriber (and so never refreshes anything).
        if (wire.type === HEARTBEAT_EVENT_TYPE) continue
        if (paused) continue
        emit(normalizeEvent(wire))
      }
    } catch (e) {
      if (!ctl.signal.aborted) rejected = options.isRejection?.(e) ?? false
    }
    // A superseded or released stream must not touch the shared timers: a hide
    // then show in the same tick starts a NEW stream whose grace/liveness timers
    // are armed before this old iterator's cleanup runs, and clearing them here
    // would leave the new stream stuck on 'reconnecting'.
    if (ctl.signal.aborted || !running || controller !== ctl) return
    if (graceTimer !== null) clearTimeout(graceTimer)
    graceTimer = null
    if (livenessTimer !== null) clearTimeout(livenessTimer)
    livenessTimer = null
    controller = null
    // Only a stream that stayed open past the dwell was healthy. One that got an
    // event and then ended at once (a server closing streams) is still a failure,
    // so the backoff grows instead of looping at the base delay.
    if (Date.now() - openedAt >= minDwell) failures = 0
    markFailure(rejected)
    const delay = rejected ? rejectedRetry : backoffDelay(failures - 1, baseDelay, maxDelay, random)
    retryTimer = setTimeout(() => {
      retryTimer = null
      void open()
    }, delay)
  }

  function closeStream() {
    clearTimers()
    if (controller) controller.abort()
    controller = null
  }

  function release() {
    // Free the server's slot (it caps concurrent streams) instead of leaving it to
    // time out. Not streaming means routes are on their own poll.
    running = false
    closeStream()
    connection = 'polling'
  }

  function onPageHide() {
    release()
  }

  function onVisibility() {
    if (typeof document === 'undefined') return
    if (document.hidden) release()
    else onPageShow()
  }

  function onPageShow() {
    if (typeof document !== 'undefined' && document.hidden) return
    if (consumers > 0 && !running) {
      running = true
      failures = 0
      connection = 'reconnecting'
      void open()
      emit({ type: 'resync', queue: '', jobId: '' })
    }
  }

  function listen() {
    if (listening || typeof window === 'undefined') return
    listening = true
    window.addEventListener('pagehide', onPageHide)
    window.addEventListener('pageshow', onPageShow)
    if (typeof document !== 'undefined') document.addEventListener('visibilitychange', onVisibility)
  }

  function unlisten() {
    if (!listening || typeof window === 'undefined') return
    listening = false
    window.removeEventListener('pagehide', onPageHide)
    window.removeEventListener('pageshow', onPageShow)
    if (typeof document !== 'undefined') document.removeEventListener('visibilitychange', onVisibility)
  }

  return {
    get connection() {
      return connection
    },
    get paused() {
      return paused
    },
    /** Epoch ms the lists were frozen at; 0 when not paused. */
    get pausedAt() {
      return pausedAt
    },
    /** True once if a stored pause was cleared on load; the app toasts it. */
    consumeResumedNotice(): boolean {
      const pending = resumedNoticePending
      resumedNoticePending = false
      if (pending) {
        try {
          storage?.setItem(PAUSED_STORAGE_KEY, '0')
        } catch {
          // best-effort
        }
      }
      return pending
    },
    get mode(): LiveMode {
      return paused ? 'paused' : connection
    },
    /** Ref-counted: one stream however many callers start it. */
    start() {
      consumers += 1
      if (running) return
      listen()
      if (typeof document !== 'undefined' && document.hidden) {
        connection = 'polling'
        return
      }
      running = true
      failures = 0
      connection = 'reconnecting'
      void open()
    },
    stop() {
      consumers = Math.max(0, consumers - 1)
      if (consumers > 0) return
      running = false
      closeStream()
      unlisten()
    },
    setPaused(next: boolean) {
      if (paused === next) return
      paused = next
      pausedAt = next ? Date.now() : 0
      try {
        storage?.setItem(PAUSED_STORAGE_KEY, next ? '1' : '0')
      } catch {
        // Persistence is best-effort.
      }
      // Catch the frozen views up the moment the reader lets go.
      if (!next) emit({ type: 'resync', queue: '', jobId: '' })
    },
    togglePaused() {
      this.setPaused(!paused)
    },
    /** Subscribe to events; returns the unsubscribe. */
    subscribe(handler: Handler): () => void {
      handlers.add(handler)
      return () => {
        handlers.delete(handler)
      }
    },
    /** Safety-poll interval for resources: slow when a stream drives them. */
    pollIntervalMs(pollMs: number, liveMs = liveSafety): number {
      return connection === 'live' ? liveMs : pollMs
    },
    get activeTimers() {
      return (retryTimer !== null ? 1 : 0) + (graceTimer !== null ? 1 : 0) + (livenessTimer !== null ? 1 : 0)
    },
    get handlerCount() {
      return handlers.size
    },
  }
}

export type LiveConnectionStore = ReturnType<typeof createLiveConnection>

/**
 * Refresh `resource` (coalesced) when a matching event arrives, and on resync.
 * `match` is called per event, so it can read state that changes after mount.
 * Returns the unsubscribe; call it from the route's onMount cleanup.
 */
export function bindLiveTo(
  connection: Pick<LiveConnectionStore, 'subscribe'>,
  resource: { schedule(delayMs?: number): void },
  match: (event: LiveEvent) => boolean,
  delayMs = 250,
): () => void {
  return connection.subscribe((event) => {
    if (event.type === 'resync' || match(event)) resource.schedule(delayMs)
  })
}

/** Does a job event concern the Jobs list's CURRENT queue filter? (read per event) */
export function jobEventMatchesQueue(event: LiveEvent, currentFilter: () => string): boolean {
  if (!event.type.startsWith('job.')) return false
  const filter = currentFilter()
  return filter === '' || event.queue === '' || event.queue === filter
}
