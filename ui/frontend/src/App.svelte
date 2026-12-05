<script lang="ts">
  import { onMount, tick } from 'svelte'
  import Dashboard from './routes/Dashboard.svelte'
  import Jobs from './routes/Jobs.svelte'
  import JobDetail from './routes/JobDetail.svelte'
  import Queues from './routes/Queues.svelte'
  import Scheduled from './routes/Scheduled.svelte'
  import Workflows from './routes/Workflows.svelte'
  import WorkflowDetail from './routes/WorkflowDetail.svelte'
  import CommandPalette from './lib/components/CommandPalette.svelte'
  import Ticker from './lib/components/Ticker.svelte'
  import NavRail from './lib/components/NavRail.svelte'
  import Toast from './lib/components/Toast.svelte'
  import { backNav } from './lib/backNav'
  import { safeDecode, setDocumentTitle, titleForPath } from './lib/pageTitle'
  import { liveEvents } from './lib/stores/liveEvents.svelte'
  import { toast } from './lib/stores/toast.svelte'
  import { start as startStats, stats, stop as stopStats } from './lib/stores/stats.svelte'

  let currentPath = $state(window.location.hash.slice(1) || '/')
  let jobId = $state<string | null>(null)
  let workflowId = $state<string | null>(null)
  let queryParams = $state<Record<string, string>>({})
  let paletteOpen = $state(false)
  let initialLoad = true
  let ComponentsDev = $state<null | typeof import('./routes/ComponentsDev.svelte').default>(null)
  let queues = $derived(stats.value?.queues.map(q => q.name) ?? [])

  function navigate(path: string) {
    window.location.hash = path
  }

  function parseHash(hash: string): { path: string; params: Record<string, string> } {
    const [pathPart, queryPart] = hash.split('?')
    const params: Record<string, string> = {}
    if (queryPart) {
      for (const pair of queryPart.split('&')) {
        const [key, value] = pair.split('=')
        if (key) params[safeDecode(key)] = safeDecode(value ?? '')
      }
    }
    return { path: pathPart || '/', params }
  }

  // Moves focus to the page's h1 so a screen reader announces the new route.
  // preventScroll: the page already scrolls itself, and focus() would jump it.
  async function focusPageTitle() {
    await tick()
    // The command palette restores focus to its opener as it closes; wait a
    // frame so the heading wins that race.
    await new Promise<void>(resolve => requestAnimationFrame(() => resolve()))
    // No h1 yet (lazy route still loading): land on the landmark so focus is not left on a removed node.
    const heading = document.querySelector<HTMLElement>('#content h1[data-page-title]')
    ;(heading ?? document.getElementById('content'))?.focus({ preventScroll: true })
  }

  function handleHashChange(event?: HashChangeEvent) {
    // Remember the Jobs list the reader just left, so a detail page can return to it with its filters.
    backNav.note(event?.oldURL)
    const raw = window.location.hash.slice(1) || '/'
    const { path, params } = parseHash(raw)
    const routeChanged = path !== currentPath
    currentPath = path
    queryParams = params
    // Query-only changes (filters writing the hash) are not navigation: no
    // title reset and no focus move. Detail routes refine the title as data loads.
    if (routeChanged || initialLoad) setDocumentTitle(titleForPath(path))
    // First load keeps the browser's own focus; only later navigations move it.
    const moveFocus = routeChanged && !initialLoad
    if (moveFocus) void focusPageTitle()
    initialLoad = false

    const jobMatch = path.match(/^\/jobs\/([^/]+)$/)
    jobId = jobMatch ? jobMatch[1] : null

    const workflowMatch = path.match(/^\/workflows\/([^/]+)$/)
    workflowId = workflowMatch ? workflowMatch[1] : null

    if (path === '/components' && !ComponentsDev) {
      // This smoke route must remain reachable from the production build for
      // preview review. Do not gate it on import.meta.env.DEV: Vite would
      // tree-shake it out of dist. It is unlinked from NavRail and lazy-loaded
      // so it ships with zero nav-visible surface and a separate gallery chunk.
      import('./routes/ComponentsDev.svelte').then(mod => {
        ComponentsDev = mod.default
        // The first focus ran before the gallery existed; land on its h1 now.
        if (moveFocus && currentPath === '/components') void focusPageTitle()
      })
    }
  }

  function inputFocused(): boolean {
    const active = document.activeElement
    if (!(active instanceof HTMLElement)) return false
    return ['INPUT', 'TEXTAREA', 'SELECT'].includes(active.tagName) || active.isContentEditable
  }

  function handleGlobalKeydown(event: KeyboardEvent) {
    if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'k') {
      event.preventDefault()
      paletteOpen = true
      return
    }
    if (event.key === 'Escape' && paletteOpen) {
      event.preventDefault()
      paletteOpen = false
      return
    }
    if (event.key === '/' && !inputFocused()) {
      const search = document.querySelector<HTMLInputElement>('input[type="search"], .filters input, input[name="search"]')
      if (search) {
        event.preventDefault()
        search.focus()
      }
    }
  }

  onMount(() => {
    startStats()
    // One stream per tab, shared by every route; routes subscribe, they never connect.
    liveEvents.start()
    // Pause is per page load. If the reader left lists frozen, say that they are live again.
    if (liveEvents.consumeResumedNotice()) toast.push({ kind: 'info', msg: 'Live updates resumed' })
    window.addEventListener('hashchange', handleHashChange)
    window.addEventListener('keydown', handleGlobalKeydown)
    handleHashChange()
    return () => {
      window.removeEventListener('hashchange', handleHashChange)
      window.removeEventListener('keydown', handleGlobalKeydown)
      stopStats()
      liveEvents.stop()
    }
  })

  function isActive(path: string): boolean {
    if (path === '/') return currentPath === '/'
    return currentPath.startsWith(path)
  }
</script>

<a
  class="skip-link"
  href="#content"
  onclick={(e) => {
    // The app routes on location.hash, so the default jump to #content would be
    // parsed as a route and replace the current page with the dashboard.
    e.preventDefault()
    const main = document.getElementById('content')
    // Land on the page title when there is one, else on the landmark itself.
    const heading = main?.querySelector<HTMLElement>('h1[data-page-title]')
    ;(heading ?? main)?.focus({ preventScroll: true })
  }}>Skip to content</a>
<div class="app">
  <Ticker />
  <NavRail {currentPath} {isActive} />
  <main id="content" class="content" tabindex="-1">
    {#if currentPath === '/'}
      <Dashboard />
    {:else if currentPath === '/jobs'}
      <Jobs {navigate} />
    {:else if jobId}
      <!-- key: remount on id change so navigating job→job (e.g. waterfall
           child links) reloads data and resets the poll/panel state. -->
      {#key jobId}
        <JobDetail id={jobId} {navigate} />
      {/key}
    {:else if currentPath === '/queues'}
      <Queues />
    {:else if currentPath === '/scheduled'}
      <Scheduled />
    {:else if currentPath === '/workflows'}
      <Workflows />
    {:else if workflowId}
      <!-- key: a different workflow id is a different page, so its data, poll and dialogs start fresh. -->
      {#key workflowId}
        <WorkflowDetail id={workflowId} {navigate} />
      {/key}
    {:else if currentPath === '/components'}
      {#if ComponentsDev}
        <ComponentsDev />
      {:else}
        <!-- Neutral placeholder: no h1 and no dashboard under the gallery's title. -->
        <p class="route-loading" role="status">Loading component gallery…</p>
      {/if}
    {:else}
      <Dashboard />
    {/if}
  </main>
</div>
<CommandPalette open={paletteOpen} onClose={() => { paletteOpen = false }} {navigate} {queues} />
<Toast />

<style>
  .skip-link {
    position: fixed;
    top: var(--sp-3);
    left: var(--sp-3);
    z-index: 100;
    transform: translateY(calc(-100% - var(--sp-4)));
    padding: var(--sp-2) var(--sp-3);
    border: var(--border-strong);
    border-radius: var(--radius-input);
    background: var(--bg-raised);
    color: var(--fg-primary);
    font-weight: var(--fw-label);
    text-decoration: none;
    transition: transform var(--dur-instant) var(--ease);
  }

  .skip-link:focus {
    transform: translateY(0);
  }

  .app {
    display: grid;
    grid-template-columns: auto minmax(0, 1fr);
    grid-template-rows: 56px minmax(0, 1fr);
    min-height: 100vh;
    background: var(--bg-base);
    color: var(--fg-primary);
  }

  .content {
    min-width: 0;
    min-height: calc(100vh - 56px);
    padding: var(--sp-6);
    background: var(--bg-base);
  }

  .route-loading {
    color: var(--fg-secondary);
    font-size: var(--fs-body);
  }

  .content:focus {
    outline: none;
  }

  @media (max-width: 1439px) {
    .content {
      padding: var(--sp-4);
    }
  }

  @media (max-width: 767px) {
    .app {
      display: block;
      padding-bottom: 56px;
    }

    .content {
      min-height: calc(100vh - 112px);
      padding: var(--sp-3);
    }
  }
</style>
