<script lang="ts">
  import { onDestroy, onMount } from 'svelte'
  import EnvPill from './EnvPill.svelte'
  import ShellStatus from './ShellStatus.svelte'
  import { icons } from '../icons'
  import { absolute } from '../time'
  import { density, toggleDensity } from '../stores/density.svelte'
  import { theme, toggleTheme } from '../stores/theme.svelte'
  import { error as statsError, lastUpdated, polling } from '../stores/stats.svelte'
  import { POLL_INTERVAL_MS, formatAge, isStale } from '../statusStrip'
  import { liveEvents } from '../stores/liveEvents.svelte'

  const appName = import.meta.env.VITE_APP_NAME ?? 'Durable Jobs'
  const env = import.meta.env.VITE_APP_ENV as 'prod' | 'staging' | 'dev' | undefined
  const version = import.meta.env.VITE_APP_VERSION as string | undefined

  let now = $state(Date.now())
  let clock: ReturnType<typeof setInterval> | null = null
  let ageMs = $derived(lastUpdated.value > 0 ? now - lastUpdated.value : Number.POSITIVE_INFINITY)
  // Before the first answer there is nothing to be stale about: a neutral "Connecting", not a red "awaiting update".
  // (A first load that FAILED is not connecting: it keeps the plain "no data yet" in the stale colours.)
  let connecting = $derived(lastUpdated.value === 0 && statsError.value === null)
  // The SAME rule as the status strip's chip (statusStrip.isStale: a failed poll, or older than 3 polls), so the
  // heartbeat and the "Stale 8s" chip can never disagree about whether the data is stale.
  let stale = $derived(!connecting && isStale({ error: statsError.value !== null, lastUpdated: lastUpdated.value }, now))
  let paused = $derived(liveEvents.paused)
  // Stale keeps ONE short word: a red dot with no words beside it asks the reader to guess. (The age lives in
  // the status strip's "Stale 8s" chip, so the heartbeat does not repeat it.) This line is about STATS freshness;
  // the Live toggle beside it is about the event STREAM, and neither borrows the other's words.
  let heartbeatText = $derived(paused ? `lists frozen at ${absolute(liveEvents.pausedAt)}` : stale && lastUpdated.value > 0 ? 'stale' : lastUpdated.value > 0 ? `updated ${formatAge(Math.max(0, ageMs))} ago` : connecting ? 'connecting' : 'no data yet')
  let liveMode = $derived(liveEvents.mode)
  // The visible word names the state; the accessible name STARTS with that exact
  // word (WCAG 2.5.3) and then says what a click does. The name changes with the
  // state, so there is no aria-pressed: a pressed state plus a changing name would
  // be announced twice.
  // The toggle names the STREAM's state only. "Connecting" is the stats answer still pending (the heartbeat's
  // word): a stream that is live while the first stats have not arrived says Live.
  let liveWord = $derived(
    liveMode === 'live' ? 'Live'
      : liveMode === 'polling' ? `Polling ${POLL_INTERVAL_MS / 1000}s`
        : liveMode === 'paused' ? 'Lists paused'
          : 'Reconnecting',
  )
  let liveHint = $derived(
    liveMode === 'live' ? 'Live: changes arrive as they happen, and the server sends a heartbeat every 10s. With nothing heard for 25s (or from an older server with no heartbeat) this reads Polling. Click to freeze the lists.'
      : liveMode === 'polling' ? `Not live: the stream is down, or nothing (not even a heartbeat) has been heard for 25s, so lists refresh every ${POLL_INTERVAL_MS / 1000}s. Click to freeze the lists.`
        : liveMode === 'paused' ? 'The lists are frozen so you can read them. The status bar still updates. Click to resume live updates.'
          : 'Connecting the live stream; lists refresh every 5s meanwhile. Click to freeze the lists.',
  )
  let liveLabel = $derived(`${liveWord}. ${liveMode === 'paused' ? 'Resume live updates' : 'Pause live updates'}`)

  // The compact age is the only freshness cue at 375 (the line and the text are
  // gone), so it must not vouch for a state the stream is not providing: frozen
  // says "frozen", and anything not live says "last Ns" (never a bare, reassuring
  // "0s").
  let compactAge = $derived(
    paused ? 'frozen'
      : connecting ? '…'
      : stale && lastUpdated.value > 0 ? 'stale'
      : lastUpdated.value === 0 ? '\u2013'
        : liveMode === 'live' ? formatAge(ageMs)
          : `last ${formatAge(Math.max(ageMs, 1000))}`,
  )

  // Announce a change of mode politely, once, never on first render or per poll.
  let announcement = $state('')
  let previousMode: string | null = null
  $effect(() => {
    const mode = liveMode
    if (previousMode !== null && mode !== previousMode) {
      announcement = mode === 'paused' ? 'Lists paused. The status bar still updates.'
        : mode === 'live' ? 'Live updates on.'
          : mode === 'polling' ? `Live stream unavailable. Refreshing every ${POLL_INTERVAL_MS / 1000} seconds.`
            : 'Reconnecting the live stream.'
    }
    previousMode = mode
  })
  let clockText = $derived(absolute(now))
  // The visible word names the current state; the name starts with it (WCAG label in name).
  let densityWord = $derived(density.value === 'dense' ? 'Compact' : 'Comfortable')
  let densityHint = $derived(
    density.value === 'dense'
      ? 'Compact rows (28px). Click for comfortable rows (40px).'
      : 'Comfortable rows (40px). Click for compact rows (28px).',
  )
  let densityLabel = $derived(
    density.value === 'dense'
      ? 'Compact row density. Switch to comfortable'
      : 'Comfortable row density. Switch to compact',
  )
  // "Durable Jobs" -> "DJ": the mark the wordmark degrades to on a narrow bar.
  const appMark = appName.split(/\s+/).filter(Boolean).map((word: string) => word[0]).join('').slice(0, 3).toUpperCase() || appName.slice(0, 2)

  onMount(() => {
    clock = setInterval(() => {
      now = Date.now()
    }, 1000)
  })

  onDestroy(() => {
    if (clock) clearInterval(clock)
  })
</script>

<header class="ticker" class:paused={liveMode === 'paused'}>
  <div class="ticker-left">
    <span class="app-identity" title={appName}>
      <span class="app-full">{appName}</span>
      <span class="app-mark" aria-hidden="true">{appMark}</span>
    </span>
    {#if env}
      <EnvPill {env} />
    {/if}
    {#if version}
      <span class="version">{version}</span>
    {/if}
    <span class="clock"><span class="ticker-label">Local</span> {clockText}</span>
    <span class:stale class:degraded={liveMode !== 'live' && !connecting} class:polling={polling.value} class="heartbeat" aria-live={stale ? 'polite' : 'off'}>
      <span class="heartbeat-line"></span>
      <span class="heartbeat-dot"></span>
      <span class="heartbeat-age" aria-hidden="true">{compactAge}</span>
      <span class="heartbeat-text">{heartbeatText}</span>
    </span>
  </div>
  <ShellStatus {now} />
  <div class="ticker-right">
    <!-- Connection state in words, and the one control that freezes lists for reading. -->
    <button class="icon-button live-toggle" class:paused={liveMode === 'paused'} data-mode={liveMode} type="button" onclick={() => liveEvents.togglePaused()} title={liveHint} aria-label={liveLabel} data-testid="live-toggle">
      <span class="live-dot" aria-hidden="true"></span>
      <span class="live-word" aria-hidden="true">{liveWord}</span>
    </button>
    <!-- Says what it is in words (Compact / Comfortable); the px figures live in the tooltip. -->
    <button class="icon-button density-toggle" type="button" onclick={toggleDensity} title={densityHint} aria-label={densityLabel}>
      <svg viewBox="0 0 24 24" aria-hidden="true"><path d={icons.rows} /></svg>
      <span class="density-word" aria-hidden="true">{densityWord}</span>
    </button>
    <span class="visually-hidden" role="status" aria-live="polite" aria-atomic="true" data-testid="live-announcer">{announcement}</span>
    <button class="icon-button theme-toggle" type="button" onclick={toggleTheme} title="Toggle theme" aria-label="Toggle theme">
      <svg viewBox="0 0 24 24" aria-hidden="true"><path d={theme.value === 'dark' ? icons.sun : icons.moon} /></svg>
    </button>
    <span class="cmd-chip" title="Open the command palette (Ctrl or Cmd + K)"><svg viewBox="0 0 24 24" aria-hidden="true"><path d={icons.command} /></svg> K</span>
  </div>
</header>

<style>
  .ticker {
    position: sticky;
    top: 0;
    z-index: 20;
    grid-column: 1 / -1;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-3);
    min-height: var(--chrome-h);
    padding: 0 var(--sp-4);
    border-bottom: var(--border-strong);
    background: var(--bg-base);
    box-shadow: inset 0 1px 0 var(--inset-sheen);
  }

  .ticker-left,
  .ticker-right {
    display: flex;
    align-items: center;
    gap: var(--sp-3);
    min-width: 0;
  }

  /* Three slots, each with its own room: the left group and the controls keep the width they need (neither
     can be squeezed or clipped), and the status strip takes whatever is left. What gives way, in order, is
     decided by the width tiers below, never by a box overflowing its neighbour. */
  .ticker-left,
  .ticker-right {
    flex: 0 0 auto;
  }

  /* (The status strip sizes itself: ShellStatus.svelte gives it `flex: 1 1 0` as a size container.) */

  /* While frozen the heartbeat reads "lists frozen at HH:MM:SS", the longest text on the bar: the clock and
     the heartbeat line go, so the strip and the controls keep their room. */
  @media (min-width: 768px) and (max-width: 1599px) {
    .ticker.paused .clock,
    .ticker.paused .heartbeat-line {
      display: none;
    }
  }

  .app-identity,
  .version,
  .clock,
  .heartbeat,
  .cmd-chip,
  .icon-button {
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
  }

  .app-mark {
    display: none;
  }

  .app-identity {
    font-size: var(--fs-section);
    font-weight: var(--fw-head);
    white-space: nowrap;
  }

  .version,
  .clock,
  .heartbeat {
    color: var(--fg-secondary);
    font-size: var(--fs-micro);
    white-space: nowrap;
  }

  .ticker-label {
    /* fg-secondary, not fg-muted: this 11px label is load-bearing (it marks
       the clock as CLIENT time) and muted is below AA at sub-16px (§6.4). */
    color: var(--fg-secondary);
    margin-right: var(--sp-1);
    text-transform: uppercase;
    letter-spacing: var(--tracking-caps);
  }

  .heartbeat {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-2);
  }

  .heartbeat-line {
    width: 24px;
    height: 2px;
    border-radius: 1px;
    background: var(--accent);
  }

  .heartbeat-dot {
    width: 6px;
    height: 6px;
    border-radius: var(--radius-round);
    background: var(--accent);
  }

  .heartbeat-age {
    display: none;
  }

  /* Not streaming (reconnecting, polling or frozen): the dot is hollow, so it
     does not vouch for freshness the stream is not providing. */
  .heartbeat.degraded .heartbeat-dot {
    background: transparent;
    box-shadow: inset 0 0 0 1.5px currentColor;
  }

  .heartbeat.polling .heartbeat-line {
    animation: heartbeat var(--dur-quick) var(--ease) infinite alternate;
  }

  .heartbeat.stale {
    color: var(--sig-danger);
  }

  .heartbeat.stale .heartbeat-line {
    background: repeating-linear-gradient(90deg, var(--sig-warn) 0 4px, transparent 4px 7px);
  }

  .heartbeat.stale .heartbeat-dot {
    background: var(--sig-danger);
  }

  @keyframes heartbeat {
    from { opacity: 0.35; }
    to { opacity: 1; }
  }

  .icon-button,
  .cmd-chip {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    height: var(--ctl-sm);
    min-width: var(--ctl-sm);
    border: var(--border);
    border-radius: var(--radius-input);
    background: var(--bg-raised);
    color: var(--fg-secondary);
  }

  .icon-button {
    cursor: pointer;
    transition: color var(--dur-instant) var(--ease), border-color var(--dur-instant) var(--ease), background var(--dur-instant) var(--ease);
  }

  .icon-button:hover:not(:disabled) {
    color: var(--fg-primary);
    border-color: var(--hairline-strong);
    background: var(--bg-sunken);
  }

  .icon-button:active:not(:disabled) {
    background: var(--hairline);
  }

  .icon-button:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  .icon-button:disabled {
    cursor: not-allowed;
    opacity: var(--opacity-disabled);
  }

  .icon-button svg,
  .cmd-chip svg {
    width: var(--icon-sm);
    height: var(--icon-sm);
  }

  svg {
    fill: none;
    stroke: currentColor;
    stroke-width: 2;
    stroke-linecap: round;
    stroke-linejoin: round;
  }

  .live-toggle {
    gap: var(--sp-2);
    padding: 0 var(--sp-2);
    /* Sized for the longest label ("Reconnecting") so the chips beside it do not
       shift when the mode changes. */
    /* 12ch of text + dot (8px at its widest) + gap + padding both sides + borders, with slack. */
    min-width: calc(12ch + 8px + var(--sp-2) * 4 + 2px + 6px);
    justify-content: flex-start;
    font-size: var(--fs-micro);
  }

  .live-dot {
    width: 6px;
    height: 6px;
    border-radius: var(--radius-round);
    background: var(--accent);
  }

  /* Reconnecting and polling are not "live": hollow dot, so the state is not colour alone. */
  .live-toggle[data-mode='reconnecting'] .live-dot,
  .live-toggle[data-mode='polling'] .live-dot {
    background: transparent;
    box-shadow: inset 0 0 0 1.5px currentColor;
  }

  .live-toggle[data-mode='reconnecting'] .live-dot {
    animation: heartbeat var(--dur-quick) var(--ease) infinite alternate;
  }

  /* Frozen reads as a different kind of control, not just different words:
     warn-tinted fill and a dashed edge with an inner line (2px of edge in all).
     The border stays 1px so the control's width does not change. */
  .live-toggle.paused {
    color: var(--fg-primary);
    border: 1px dashed var(--sig-warn);
    box-shadow: inset 0 0 0 1px var(--sig-warn);
    background: color-mix(in srgb, var(--sig-warn) 18%, var(--bg-raised));
  }

  .live-toggle.paused .live-dot {
    /* Two bars: a pause glyph, so the frozen state is not colour alone. */
    border-radius: 0;
    width: 8px;
    height: 10px;
    background: linear-gradient(90deg, currentColor 0 3px, transparent 3px 5px, currentColor 5px 8px);
  }

  .density-toggle {
    gap: var(--sp-1);
    padding: 0 var(--sp-2);
  }

  .density-toggle span {
    font-size: var(--fs-micro);
  }

  .cmd-chip {
    padding: 0 var(--sp-2);
    font-size: var(--fs-micro);
  }

  .cmd-chip {
    gap: var(--sp-1);
    color: var(--fg-secondary);
  }

  /* Width tiers for the bar (the strip's own container query then picks long chips, short chips or no rate chip
     from what is left): below 1440 the local clock goes (the heartbeat is the freshness cue; the clock is only
     context); below 1280 the density control keeps its icon and its word returns at 1280; below 1024 the
     wordmark becomes its mark, the heartbeat text gives way to the compact age (as on a phone) and the
     decorative shortcut chip goes. */
  @media (min-width: 768px) and (max-width: 1439px) {
    .clock {
      display: none;
    }
  }

  @media (min-width: 768px) and (max-width: 1279px) {
    .density-toggle .density-word {
      display: none;
    }

    .density-toggle {
      padding: 0;
    }
  }

  @media (min-width: 768px) and (max-width: 1023px) {
    .cmd-chip {
      display: none;
    }

    .app-full {
      display: none;
    }

    .app-mark {
      display: inline;
      letter-spacing: var(--tracking-caps);
    }

    .heartbeat-line {
      display: none;
    }

    .heartbeat > .heartbeat-text {
      position: absolute;
      width: 1px;
      height: 1px;
      overflow: hidden;
      clip: rect(0, 0, 0, 0);
    }

    .heartbeat-age {
      display: inline;
    }
  }

  /* Narrow bar: the status chips keep their words and wrap to their own row.
     What goes first is the clock, the version, the env pill and the density
     control, then the wordmark degrades to its two-letter mark. */
  @media (max-width: 767px) {
    .ticker {
      flex-wrap: wrap;
      row-gap: var(--sp-1);
      padding: var(--sp-1) var(--sp-3);
    }

    .clock,
    .version,
    :global(.env-pill),
    .density-toggle,
    .cmd-chip {
      display: none;
    }

    .ticker-left {
      gap: var(--sp-2);
      flex: 1 1 auto;
    }

    :global(.shell-status) {
      order: 3;
      flex: 1 0 100%;
    }

    .app-full {
      display: none;
    }

    .app-mark {
      display: inline;
      letter-spacing: var(--tracking-caps);
    }

    /* Keep only the heartbeat dot here. Its text stays in the accessibility tree. */
    .heartbeat-line {
      display: none;
    }

    .heartbeat > .heartbeat-text {
      position: absolute;
      width: 1px;
      height: 1px;
      overflow: hidden;
      clip: rect(0, 0, 0, 0);
    }

    .ticker-right {
      flex: 0 0 auto;
    }

    .live-toggle,
    .theme-toggle {
      min-height: var(--ctl-touch);
    }

    .theme-toggle {
      min-width: var(--ctl-touch);
    }

    /* The line is gone at this width; the age keeps freshness a number, not only a dot. */
    .heartbeat-age {
      display: inline;
    }
  }
  /* Under 640px the bar is ONE row: wordmark and heartbeat on the left, the strip (a single summary chip when
     there are several problems) in the middle, and the Live dot and theme button on the right. Fixed chrome is
     this row plus the bottom tab bar, under 150px in all. */
  @media (max-width: 639px) {
    .ticker {
      flex-wrap: nowrap;
      min-height: calc(var(--ctl-touch) + var(--sp-2));
      row-gap: 0;
    }

    .ticker-left {
      flex: 0 0 auto;
    }

    :global(.shell-status) {
      order: 0;
      flex: 1 1 0;
      min-width: 0;
      flex-wrap: nowrap;
      justify-content: flex-end;
      overflow: visible;
    }

    .live-toggle {
      min-width: var(--ctl-touch);
      width: var(--ctl-touch);
      padding: 0;
      justify-content: center;
    }

    .live-word {
      display: none;
    }
  }
</style>
