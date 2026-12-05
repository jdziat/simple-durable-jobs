<script lang="ts">
  import { onDestroy, onMount } from 'svelte'
  import EnvPill from './EnvPill.svelte'
  import ShellStatus from './ShellStatus.svelte'
  import { icons } from '../icons'
  import { absolute, relative } from '../time'
  import { density, toggleDensity } from '../stores/density.svelte'
  import { theme, toggleTheme } from '../stores/theme.svelte'
  import { lastUpdated, polling } from '../stores/stats.svelte'
  import { STALE_AFTER_MS } from '../statusStrip'

  const appName = import.meta.env.VITE_APP_NAME ?? 'Durable Jobs'
  const env = import.meta.env.VITE_APP_ENV as 'prod' | 'staging' | 'dev' | undefined
  const version = import.meta.env.VITE_APP_VERSION as string | undefined

  let now = $state(Date.now())
  let clock: ReturnType<typeof setInterval> | null = null
  let ageMs = $derived(lastUpdated.value > 0 ? now - lastUpdated.value : Number.POSITIVE_INFINITY)
  let stale = $derived(ageMs > STALE_AFTER_MS)
  let heartbeatText = $derived(lastUpdated.value > 0 ? `${stale ? 'last update' : 'updated'} ${relative(lastUpdated.value).replace(' ago', '')} ago` : 'awaiting update')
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

<header class="ticker">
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
    <span class:stale class:polling={polling.value} class="heartbeat" aria-live={stale ? 'polite' : 'off'}>
      <span class="heartbeat-line"></span>
      <span class="heartbeat-dot"></span>
      <span>{heartbeatText}</span>
    </span>
  </div>
  <ShellStatus {now} />
  <div class="ticker-right">
    <!-- Says what it is in words (Compact / Comfortable); the px figures live in the tooltip. -->
    <button class="icon-button density-toggle" type="button" onclick={toggleDensity} title={densityHint} aria-label={densityLabel}>
      <svg viewBox="0 0 24 24" aria-hidden="true"><path d={icons.rows} /></svg>
      <span aria-hidden="true">{densityWord}</span>
    </button>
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

    .heartbeat > span:last-child {
      position: absolute;
      width: 1px;
      height: 1px;
      overflow: hidden;
      clip: rect(0, 0, 0, 0);
    }

    .ticker-right {
      flex: 0 0 auto;
    }
  }
</style>
