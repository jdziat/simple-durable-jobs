// createResource: the one data-loading primitive every route (and the shared
// stats store) uses. It owns, in one place, the things each route used to
// hand-roll badly:
//
//  - loading / data / error / lastUpdated / stale state (reactive)
//  - single-flight: a refresh while one is in flight joins it instead of
//    stacking a second request, and queues exactly ONE follow-up for when it
//    lands (the in-flight response may predate what prompted the ask).
//    refresh({ restart: true }) is the explicit way to supersede it (a filter
//    changed, so the old answer is wrong)
//  - cancellation: dispose() aborts the in-flight request via AbortSignal
//  - a generation guard: a response that is not for the newest request is
//    dropped, even if a fetcher ignores its signal
//  - visibility-aware polling: a hidden tab backs off to hiddenPollMs and
//    refreshes the moment it is shown again
//  - tracked timers: the polling interval and the debounce are the only timers
//    this primitive owns, both cleared by dispose()
//
// Nothing here throws into the caller: a failed fetch becomes `error`, and the
// returned promise from refresh() always resolves.

export interface ResourceOptions<T> {
  /** Fetch the data. Pass `signal` to the RPC so dispose()/restart really aborts. */
  fetcher: (signal: AbortSignal) => Promise<T>
  /**
   * Poll interval in ms, re-read on every cycle (so it can speed up or slow down
   * as the live stream connects or drops). Return 0 or a negative number for
   * "do not poll right now". Omit for a resource that never polls on its own.
   */
  intervalMs?: number | (() => number)
  /** Data older than this is `stale`. Default: 3 poll intervals, else never. */
  staleAfterMs?: number
  /**
   * For data the server serves from a short-TTL cache (queue depth is cached for
   * 2s): after a refresh caused by a change (schedule() or settle: true), refresh
   * once more this many ms later, so a read that landed inside the cache window
   * is corrected without waiting for the safety poll. One extra request, tracked
   * and cleared like every other timer. Omit for uncached data.
   */
  settleAfterMs?: number
  /** Poll interval while the tab is hidden (default 60s): nobody is looking, so back off. */
  hiddenPollMs?: number
  /** Clock source, injectable for tests. */
  now?: () => number
  /**
   * When true, automatic refreshes (poll and live-event debounce) are skipped
   * while this returns true. Explicit refresh() calls still go through: the user
   * asked for those. This is the "pause live updates" hook.
   */
  frozen?: () => boolean
}

export interface RefreshOptions {
  /**
   * Abort any in-flight request and start a new one. Use when the request's
   * inputs changed (filter, page), so the in-flight answer would be for the
   * wrong question.
   */
  restart?: boolean
  /** After this refresh, run the one settle refresh (needs settleAfterMs). Use after a mutation. */
  settle?: boolean
  /** Show `loading` even though data already exists (skeletons on filter change). */
  foreground?: boolean
}

export interface Resource<T> {
  readonly data: T | undefined
  /** True until the first answer or failure, and during a foreground refresh. */
  readonly loading: boolean
  /** True while any request is pending, including quiet background refreshes. */
  readonly refreshing: boolean
  readonly error: string | null
  /** Epoch ms of the last successful load; 0 before the first. */
  readonly lastUpdated: number
  /** Last-good data is older than staleAfterMs, or the latest refresh failed. */
  readonly stale: boolean
  refresh(options?: RefreshOptions): Promise<void>
  /** Coalesced automatic refresh (used by live events); fires within delayMs. Respects `frozen`. */
  schedule(delayMs?: number): void
  /** Begin polling (idempotent). The first request is issued immediately. */
  start(): void
  /** Stop polling and cancel a pending debounce; keeps data. In-flight request completes. */
  stop(): void
  /** Abort everything and clear every timer. The resource is inert afterwards. */
  dispose(): void
  /** Test/inspection hook: number of timers currently armed (must be 0 after dispose). */
  readonly activeTimers: number
}

function errorMessage(e: unknown): string {
  if (e instanceof Error && e.message) return e.message
  return 'Request failed'
}

export function createResource<T>(options: ResourceOptions<T>): Resource<T> {
  const now = options.now ?? Date.now

  let data = $state<T | undefined>(undefined)
  let error = $state<string | null>(null)
  let lastUpdated = $state(0)
  let pending = $state(false)
  let foregroundPending = $state(false)
  let generation = 0
  let inFlight: Promise<void> | null = null
  let controller: AbortController | null = null
  let pollTimer: ReturnType<typeof setTimeout> | null = null
  let debounceTimer: ReturnType<typeof setTimeout> | null = null
  let settleTimer: ReturnType<typeof setTimeout> | null = null
  // A refresh asked for while one is in flight: the in-flight response may predate
  // whatever prompted the ask (an event), so exactly one follow-up runs after it.
  let dirty = false
  let dirtySettle = false
  let started = false
  let disposed = false

  function currentInterval(): number {
    const raw = typeof options.intervalMs === 'function' ? options.intervalMs() : options.intervalMs
    return raw !== undefined && Number.isFinite(raw) ? raw : 0
  }

  function staleAfter(): number {
    if (options.staleAfterMs !== undefined) return options.staleAfterMs
    const interval = currentInterval()
    return interval > 0 ? interval * 3 : Number.POSITIVE_INFINITY
  }

  function clearPoll() {
    if (pollTimer !== null) clearTimeout(pollTimer)
    pollTimer = null
  }

  function clearDebounce() {
    if (debounceTimer !== null) clearTimeout(debounceTimer)
    debounceTimer = null
  }

  function clearSettle() {
    if (settleTimer !== null) clearTimeout(settleTimer)
    settleTimer = null
  }

  function armSettle() {
    const after = options.settleAfterMs
    if (after === undefined || after <= 0 || disposed) return
    clearSettle()
    settleTimer = setTimeout(() => {
      settleTimer = null
      // A frozen list stays frozen: the settle is an automatic refresh too.
      if (!disposed && !(options.frozen?.() ?? false)) void refresh()
    }, after)
  }

  function isHidden(): boolean {
    return typeof document !== 'undefined' && document.hidden === true
  }

  // A hidden tab backs off; becoming visible refreshes at once (data may be old).
  function onVisibility() {
    if (!started || disposed) return
    if (isHidden()) {
      armPoll()
    } else if (options.frozen?.() ?? false) {
      armPoll()
    } else {
      void refresh()
    }
  }

  function armPoll() {
    clearPoll()
    if (!started || disposed) return
    let interval = currentInterval()
    if (interval > 0 && isHidden()) interval = Math.max(interval, options.hiddenPollMs ?? 60_000)
    if (interval <= 0) {
      // Not polling right now (e.g. a healthy live stream drives refreshes). Look
      // again soon so a dropped stream resumes polling without a restart.
      pollTimer = setTimeout(() => {
        pollTimer = null
        armPoll()
      }, 1000)
      return
    }
    pollTimer = setTimeout(() => {
      pollTimer = null
      if (!(options.frozen?.() ?? false)) void refresh()
      else armPoll()
    }, interval)
  }

  function refresh(opts: RefreshOptions = {}): Promise<void> {
    if (disposed) return Promise.resolve()
    if (inFlight && !opts.restart) {
      if (opts.foreground) foregroundPending = true
      // Join the flight, and remember to ask again: single-flight must not swallow
      // a refresh whose trigger happened after the in-flight request was sent.
      dirty = true
      dirtySettle ||= !!opts.settle
      return inFlight
    }
    if (opts.restart && controller) controller.abort()
    // A restart answers the newest question, so any queued follow-up is moot.
    dirty = false
    dirtySettle = false

    const mine = ++generation
    const ctl = new AbortController()
    controller = ctl
    pending = true
    // Skeletons only when asked for, or when there is nothing on screen yet.
    foregroundPending = !!opts.foreground || data === undefined
    // A refresh that is about to answer supersedes a queued debounce.
    clearDebounce()

    const run = (async () => {
      try {
        const next = await options.fetcher(ctl.signal)
        if (disposed || mine !== generation) return
        data = next
        error = null
        lastUpdated = now()
      } catch (e) {
        if (disposed || mine !== generation) return
        // An abort that is not ours (nothing superseded us) is still not a
        // user-visible failure of the data; ignore it.
        if (ctl.signal.aborted) return
        error = errorMessage(e)
      } finally {
        if (mine === generation && !disposed) {
          pending = false
          foregroundPending = false
          inFlight = null
          controller = null
          armPoll()
          if (opts.settle) armSettle()
        }
      }
      if (dirty && mine === generation && !disposed) {
        const settle = dirtySettle
        dirty = false
        dirtySettle = false
        await refresh({ settle })
      }
    })()
    inFlight = run
    return run
  }

  function schedule(delayMs = 250) {
    if (disposed || !started) return
    if (options.frozen?.() ?? false) return
    // Coalesce, do not slide: a steady event stream must not push the refresh out
    // forever, so an armed timer is left alone and fires within delayMs.
    if (debounceTimer !== null) return
    debounceTimer = setTimeout(() => {
      debounceTimer = null
      if (options.frozen?.() ?? false) return
      void refresh({ settle: true })
    }, delayMs)
  }

  function start() {
    if (disposed || started) return
    started = true
    if (typeof document !== 'undefined') document.addEventListener('visibilitychange', onVisibility)
    void refresh()
  }

  function unlistenVisibility() {
    if (typeof document !== 'undefined') document.removeEventListener('visibilitychange', onVisibility)
  }

  function stop() {
    started = false
    unlistenVisibility()
    clearPoll()
    clearDebounce()
    clearSettle()
  }

  function dispose() {
    disposed = true
    started = false
    unlistenVisibility()
    generation += 1
    clearPoll()
    clearDebounce()
    clearSettle()
    if (controller) controller.abort()
    controller = null
    inFlight = null
    pending = false
    foregroundPending = false
  }

  return {
    get data() {
      return data
    },
    get loading() {
      // Nothing to show and no failure to show yet counts as loading even before
      // the first request is issued, so a route never flashes its empty state.
      return (data === undefined && error === null) || (pending && foregroundPending)
    },
    get refreshing() {
      return pending
    },
    get error() {
      return error
    },
    get lastUpdated() {
      return lastUpdated
    },
    get stale() {
      if (lastUpdated === 0) return false
      // Age is read from the clock on access, so a consumer that already re-renders
      // on a tick (the Ticker) sees it flip without this primitive owning a timer.
      return error !== null || now() - lastUpdated > staleAfter()
    },
    refresh,
    schedule,
    start,
    stop,
    dispose,
    get activeTimers() {
      return (pollTimer !== null ? 1 : 0) + (debounceTimer !== null ? 1 : 0) + (settleTimer !== null ? 1 : 0)
    },
  }
}

/**
 * A trailing debounce with an owned, cancellable timer handle. Routes use it for
 * filter input so the handle lives in one place and cancel() on unmount is one call.
 */
export function createDebounce(fn: () => void, ms: number) {
  let timer: ReturnType<typeof setTimeout> | null = null
  return {
    call() {
      if (timer !== null) clearTimeout(timer)
      timer = setTimeout(() => {
        timer = null
        fn()
      }, ms)
    },
    cancel() {
      if (timer !== null) clearTimeout(timer)
      timer = null
    },
    get pending() {
      return timer !== null
    },
  }
}

/**
 * A trailing debounce whose callback learns whether ANY call in the burst asked
 * for a page reset. The flag ORs across calls and clears when the timer fires, so
 * a reset request is never lost to a later call that did not ask for one.
 */
export function createResetDebounce(fn: (resetPage: boolean) => void, ms: number) {
  let timer: ReturnType<typeof setTimeout> | null = null
  let reset = false
  return {
    call(resetPage = true) {
      reset ||= resetPage
      if (timer !== null) clearTimeout(timer)
      timer = setTimeout(() => {
        timer = null
        const wanted = reset
        reset = false
        fn(wanted)
      }, ms)
    },
    cancel() {
      if (timer !== null) clearTimeout(timer)
      timer = null
      reset = false
    },
    get pending() {
      return timer !== null
    },
  }
}
