<script lang="ts">
  import { icons, type IconName } from '../icons'
  import { stats } from '../stores/stats.svelte'

  interface Item {
    label: string
    href: string
    path: string
    icon: IconName
  }

  let {
    isActive,
    label = 'Primary',
    counts,
    startExpanded,
  }: {
    currentPath: string
    isActive: (path: string) => boolean
    /** Accessible name of the landmark; a page with several rails (the gallery) must make them distinct. */
    label?: string
    /** Preview override for the component gallery. The app reads the live stats store. */
    counts?: { failed: number; pausedQueues: number }
    startExpanded?: boolean
  } = $props()

  const items: Item[] = [
    { label: 'Dashboard', href: '#/', path: '/', icon: 'dashboard' },
    { label: 'Jobs', href: '#/jobs', path: '/jobs', icon: 'jobs' },
    { label: 'Queues', href: '#/queues', path: '/queues', icon: 'queue' },
    { label: 'Scheduled', href: '#/scheduled', path: '/scheduled', icon: 'calendar' },
    { label: 'Workflows', href: '#/workflows', path: '/workflows', icon: 'workflow' },
  ]

  function initialExpanded() {
    // typeof reads the global, and a blocked-storage browser throws on that read: keep it inside the try.
    try {
      if (typeof localStorage === 'undefined') return false
      return localStorage.getItem('blackbox-rail') === 'expanded'
    } catch {
      return false
    }
  }

  interface Badge {
    tone: 'danger' | 'paused'
    /** Visible number, capped so it fits the 56px rail. */
    count: string
    /** Visible word, shown only when the rail is expanded or on the mobile bar. */
    word: string
    /** Full accessible name; the visible parts are aria-hidden. */
    name: string
  }

  // startExpanded seeds the state once; later changes are the user's toggle.
  // svelte-ignore state_referenced_locally
  let expanded = $state(startExpanded ?? initialExpanded())
  let failed = $derived(counts ? counts.failed : (stats.value?.totalFailed ?? 0))
  let pausedQueues = $derived(counts ? counts.pausedQueues : (stats.value?.queues.filter(q => q.isPaused).length ?? 0))

  function badgeFor(item: Item): Badge | null {
    if (item.path === '/jobs' && failed > 0) {
      return { tone: 'danger', count: failed > 99 ? '99+' : String(failed), word: 'failed', name: `${failed} failed ${failed === 1 ? 'job' : 'jobs'}` }
    }
    if (item.path === '/queues' && pausedQueues > 0) {
      return { tone: 'paused', count: pausedQueues > 99 ? '99+' : String(pausedQueues), word: 'paused', name: `${pausedQueues} paused ${pausedQueues === 1 ? 'queue' : 'queues'}` }
    }
    return null
  }

  function toggleRail() {
    expanded = !expanded
    try {
      localStorage.setItem('blackbox-rail', expanded ? 'expanded' : 'collapsed')
    } catch {
      // Persistence is best-effort.
    }
  }
</script>

<nav class:expanded class="nav-rail" aria-label={label}>
  <div class="nav-links">
    {#each items as item (item.path)}
      {@const badge = badgeFor(item)}
      <!-- The link's name comes from its content (label + badge text), so it is
           e.g. "Jobs 7 failed jobs". No aria-label override, which would hide the badge. -->
      <a href={item.href} class:active={isActive(item.path)} aria-current={isActive(item.path) ? 'page' : undefined}>
        <svg viewBox="0 0 24 24" aria-hidden="true"><path d={icons[item.icon]} /></svg>
        <span class="nav-label">{item.label}</span>
        {#if badge}
          <span class="nav-badge {badge.tone}" data-badge={badge.tone}>
            <span aria-hidden="true"><span class="badge-count">{badge.count}</span><span class="badge-word">{badge.word}</span></span>
            <span class="visually-hidden">{badge.name}</span>
          </span>
        {/if}
      </a>
    {/each}
  </div>
  <button class="rail-toggle" type="button" onclick={toggleRail} aria-label={expanded ? 'Collapse navigation' : 'Expand navigation'} aria-expanded={expanded}>
    <svg viewBox="0 0 24 24" aria-hidden="true"><path d={icons.chevron} /></svg>
  </button>
</nav>

<style>
  .nav-rail {
    position: sticky;
    top: var(--chrome-h);
    z-index: 10;
    display: flex;
    flex-direction: column;
    width: var(--chrome-h);
    height: calc(100vh - var(--chrome-h));
    border-right: var(--border-strong);
    background: var(--bg-base);
    box-shadow: inset 1px 0 0 var(--inset-sheen);
    transition: width var(--dur-settle) var(--ease);
  }

  .nav-rail.expanded {
    width: 200px;
  }

  .nav-links {
    display: flex;
    flex-direction: column;
    gap: var(--sp-1);
    padding: var(--sp-2) 0;
  }

  .nav-links a,
  .rail-toggle {
    position: relative;
    display: flex;
    align-items: center;
    min-height: var(--ctl-touch);
    border: 0;
    border-left: 3px solid transparent;
    background: transparent;
    color: var(--fg-secondary);
    text-decoration: none;
    cursor: pointer;
    transition: color var(--dur-instant) var(--ease), background var(--dur-instant) var(--ease);
  }

  .nav-links a {
    padding: 0 var(--sp-2);
    gap: var(--sp-3);
  }

  .nav-links a:hover,
  .rail-toggle:hover {
    color: var(--fg-primary);
    background: var(--bg-raised);
  }

  .nav-links a:active,
  .rail-toggle:active {
    background: var(--bg-sunken);
  }

  /* Inset ring: the rail clips overflow at its edge, an outer offset ring
     would be cut off on the left side. */
  .nav-links a:focus-visible,
  .rail-toggle:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: -2px;
  }

  .nav-links a.active {
    color: var(--fg-primary);
    border-left-color: var(--accent);
    /* A tint of the accent, not bg-raised: in the light theme raised is white
       on an almost-white rail and the tile vanished. */
    background: color-mix(in srgb, var(--accent) 14%, var(--bg-base));
    box-shadow: inset 0 1px 0 var(--inset-sheen);
  }

  svg {
    flex: 0 0 var(--icon-md);
    width: var(--icon-md);
    height: var(--icon-md);
    fill: none;
    stroke: currentColor;
    stroke-width: 1.75;
    stroke-linecap: round;
    stroke-linejoin: round;
  }

  /* Label: screen-reader text by default; a hover/focus flyout on the collapsed
     rail, inline text when expanded, and a visible caption on the mobile bar. */
  .nav-label {
    position: absolute;
    width: 1px;
    height: 1px;
    padding: 0;
    margin: -1px;
    overflow: hidden;
    clip: rect(0, 0, 0, 0);
    white-space: nowrap;
    border: 0;
    font-size: var(--fs-emph);
    font-weight: var(--fw-label);
  }

  /* One badge treatment: a tinted pill. Danger for failed jobs, paused for
     paused queues. Never a dot plus a count. */
  .nav-badge {
    position: absolute;
    top: var(--sp-1);
    right: var(--sp-1);
    display: inline-flex;
    align-items: center;
    min-width: var(--sp-5);
    height: var(--sp-4);
    padding: 0 var(--sp-1);
    justify-content: center;
    /* Solid outline: a 55% tint of the grey paused tone fell under 3:1 on the light rail. */
    border: 1px solid var(--badge-fg);
    border-radius: var(--radius-pill);
    background: var(--badge-bg);
    color: var(--badge-fg);
    font-family: var(--font-mono);
    font-size: var(--fs-micro);
    font-feature-settings: var(--num);
    line-height: 1;
    white-space: nowrap;
  }

  .nav-badge.danger {
    --badge-fg: var(--sig-danger);
    --badge-bg: var(--sig-danger-bg);
  }

  .nav-badge.paused {
    --badge-fg: var(--sig-paused);
    --badge-bg: var(--sig-paused-bg);
  }

  .badge-word {
    display: none;
    margin-left: var(--sp-1);
  }

  .rail-toggle {
    justify-content: center;
    margin-top: auto;
    min-height: var(--sp-10);
    border-top: var(--border);
  }

  .expanded .rail-toggle svg {
    transform: rotate(180deg);
  }

  /* Collapsed rail (always below 1024px, or when not expanded): label flyout on
     hover and keyboard focus. */
  @media (min-width: 768px) and (max-width: 1023px) {
    .nav-links a:hover .nav-label,
    .nav-links a:focus-visible .nav-label {
      position: absolute;
      top: 50%;
      left: calc(100% + var(--sp-1));
      width: auto;
      height: auto;
      margin: 0;
      padding: var(--sp-1) var(--sp-2);
      overflow: visible;
      clip: auto;
      transform: translateY(-50%);
      border: var(--border-strong);
      border-radius: var(--radius-input);
      background: var(--bg-raised);
      color: var(--fg-primary);
      box-shadow: var(--elev-2);
      pointer-events: none;
      z-index: 30;
    }
  }

  @media (min-width: 1024px) {
    .nav-rail:not(.expanded) .nav-links a:hover .nav-label,
    .nav-rail:not(.expanded) .nav-links a:focus-visible .nav-label {
      position: absolute;
      top: 50%;
      left: calc(100% + var(--sp-1));
      width: auto;
      height: auto;
      margin: 0;
      padding: var(--sp-1) var(--sp-2);
      overflow: visible;
      clip: auto;
      transform: translateY(-50%);
      border: var(--border-strong);
      border-radius: var(--radius-input);
      background: var(--bg-raised);
      color: var(--fg-primary);
      box-shadow: var(--elev-2);
      pointer-events: none;
      z-index: 30;
    }

    .expanded .nav-label {
      position: static;
      width: auto;
      height: auto;
      margin: 0;
      overflow: visible;
      clip: auto;
    }

    /* Expanded rail has room for the word: "7 failed", "2 paused". */
    .expanded .nav-badge {
      position: static;
      margin-left: auto;
    }

    .expanded .badge-word {
      display: inline;
    }
  }

  @media (max-width: 1023px) {
    .nav-rail,
    .nav-rail.expanded {
      width: var(--chrome-h);
    }
  }

  @media (max-width: 767px) {
    .nav-rail,
    .nav-rail.expanded {
      position: fixed;
      top: auto;
      right: 0;
      bottom: 0;
      left: 0;
      width: 100%;
      height: var(--chrome-h);
      border-top: var(--border-strong);
      border-right: 0;
    }

    .nav-links {
      display: grid;
      grid-template-columns: repeat(5, 1fr);
      width: 100%;
      padding: 0;
    }

    .nav-links a {
      flex-direction: column;
      justify-content: center;
      gap: var(--sp-1);
      min-height: var(--chrome-h);
      padding: 0;
      border-left: 0;
      border-top: 3px solid transparent;
    }

    .nav-links a.active {
      border-top-color: var(--accent);
      border-left-color: transparent;
    }

    /* Text labels are always visible on the bar. */
    .nav-links .nav-label {
      position: static;
      width: auto;
      height: auto;
      margin: 0;
      overflow: visible;
      clip: auto;
      font-size: var(--fs-micro);
      line-height: 1;
    }

    /* Count sits on the icon's top-right corner; the caption already says what it is.
       Legible pill: 18px tall, 12px text, inside the 75px tab so it never clips. */
    .nav-badge {
      top: 2px;
      right: auto;
      left: calc(50% + 2px);
      min-width: 20px;
      height: 18px;
      padding: 0 var(--sp-1);
      font-size: var(--fs-label);
      font-weight: var(--fw-label);
    }

    .rail-toggle {
      display: none;
    }
  }
</style>
