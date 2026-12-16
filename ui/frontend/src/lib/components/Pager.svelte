<script lang="ts">
  // The one pager for every paged list (Jobs, Workflows). A list renders it twice, `position="top"` and
  // `position="bottom"`, from the same `page`/`total`/`onGo`: there is no state in here that the two
  // instances share, so they cannot disagree. The page arithmetic is lib/pagerModel.ts.
  //
  // Jump to a page: type in the "Go to page" box, then Enter, the Go button or leaving the box commits.
  // Only whole numbers 1..N count; anything else resets the box to the current page and says
  // "Enter 1 to N" beside it. The box is a text input (inputmode numeric), not type=number, so the
  // Up/Down arrow keys never change the page behind the reader's back. There are no keyboard shortcuts
  // here: the Jobs j/k/x/? layer stands down in an input, and nothing is registered globally.
  //
  // Scroll and focus after a change (one rule): focus STAYS on the control that was used (or on that
  // instance's page box when that control just became disabled, e.g. Next on the last page), and it is
  // put back once the new page has loaded. Using the BOTTOM pager also scrolls the list's top into view
  // (`scrollTo`), so the reader lands on the first row of the new page, not on its last.
  import { tick } from 'svelte'
  import Button from './Button.svelte'
  import { clampPage, entryHint, pageAnnouncement, pageCount, pageMoves, parsePageEntry, rangeText, DEFAULT_PAGE_SIZE } from '../pagerModel'

  let {
    page,
    total,
    pageSize = DEFAULT_PAGE_SIZE,
    position,
    onGo,
    busy = false,
    /** True when one page needs no controls (Workflows): the top copy is absent and the bottom one says only the range. */
    quietSingle = false,
    /** id of the list this pager belongs to. The bottom pager scrolls it into view after a change. */
    scrollTo,
    /** Makes the landmark's name unique when a page holds several pagers (the component gallery). */
    context = '',
  }: {
    page: number
    total: number
    pageSize?: number
    position: 'top' | 'bottom'
    onGo: (page: number) => void
    busy?: boolean
    quietSingle?: boolean
    scrollTo?: string
    context?: string
  } = $props()

  let pages = $derived(pageCount(total, pageSize))
  let current = $derived(clampPage(page, pages))
  let moves = $derived(pageMoves(current, pages))
  let single = $derived(pages <= 1 && page <= 1)
  let controls = $derived(!(quietSingle && single))
  let hidden = $derived(quietSingle && single && position === 'top')
  let label = $derived(`Pagination, ${position}${context ? `, ${context}` : ''}`)

  const hintId = `pager-hint-${Math.random().toString(36).slice(2, 9)}`
  let draft = $state('')
  let hint = $state('')
  let announcement = $state('')
  let input = $state<HTMLInputElement>()
  let root = $state<HTMLElement>()
  // The control the reader used: focus returns there once the page has loaded.
  let used: HTMLElement | null = null
  let usedAt = 0

  // The box shows the current page. It follows the page (a Next click, a back button, a clamp) and not
  // the poll, so a half-typed number survives a refresh.
  let lastShown = 0
  $effect(() => {
    const shown = current
    if (shown === lastShown) return
    // Skip the announcement on first render; every later change is said once (never per poll).
    if (lastShown !== 0 && position === 'top') announcement = pageAnnouncement(shown, pages)
    lastShown = shown
    draft = String(shown)
    hint = ''
  })

  // Put focus back once a requested change has landed (the buttons are disabled while it loads).
  $effect(() => {
    if (busy || !used) return
    const target = used
    const moved = current !== usedAt
    used = null
    if (!moved || !root?.contains(target)) return
    void tick().then(() => {
      const el = target.isConnected && !(target as HTMLButtonElement).disabled ? target : input
      el?.focus({ preventScroll: true })
    })
  })

  function go(next: number, via: HTMLElement | null) {
    const bounded = clampPage(next, pages)
    if (bounded === current || busy) {
      draft = String(current)
      return
    }
    used = via
    usedAt = current
    if (position === 'bottom' && scrollTo) document.getElementById(scrollTo)?.scrollIntoView({ block: 'start' })
    onGo(bounded)
  }

  function commit(via: HTMLElement | null) {
    const entry = parsePageEntry(draft, pages)
    if (!entry.ok) {
      draft = String(current)
      hint = entryHint(pages)
      return
    }
    hint = ''
    go(entry.page, via)
  }

  function onKeydown(event: KeyboardEvent) {
    if (event.key !== 'Enter' || event.isComposing) return
    event.preventDefault()
    commit(input ?? null)
  }

  function onInput() {
    hint = ''
  }

  function click(event: MouseEvent, next: () => number) {
    go(next(), event.currentTarget instanceof HTMLElement ? event.currentTarget : null)
  }
</script>

{#if !hidden}
  <nav class="pagination" bind:this={root} aria-label={label} data-position={position}>
    <span class="range" data-testid="pager-range">{rangeText(total, current, pageSize)}</span>
    {#if controls}
      <div class="controls">
        <Button variant="secondary" touch class="pg-square" disabled={busy || !moves.first} ariaLabel="First page" onclick={(e) => click(e, () => 1)}>
          <span aria-hidden="true">«</span>
        </Button>
        <Button variant="secondary" touch class="pg-prev" disabled={busy || !moves.prev} onclick={(e) => click(e, () => current - 1)}>
          <span class="word">Previous</span><span class="glyph" aria-hidden="true">‹</span>
        </Button>
        <div class="jump">
          <label class="jump-label">
            <span class="jump-word">Page</span>
            <input
              bind:this={input}
              bind:value={draft}
              class="jump-input"
              type="text"
              inputmode="numeric"
              autocomplete="off"
              spellcheck="false"
              name="page"
              aria-label="Go to page"
              aria-current="page"
              aria-invalid={hint ? 'true' : undefined}
              aria-describedby={hint ? hintId : undefined}
              readonly={busy}
              onkeydown={onKeydown}
              oninput={onInput}
              onblur={() => { if (draft.trim() !== String(current)) commit(null) }}
            />
          </label>
          <span class="of">of {pages}</span>
          <Button variant="secondary" touch class="pg-go" disabled={busy} onclick={() => commit(input ?? null)}>Go</Button>
        </div>
        <Button variant="secondary" touch class="pg-next" disabled={busy || !moves.next} onclick={(e) => click(e, () => current + 1)}>
          <span class="word">Next</span><span class="glyph" aria-hidden="true">›</span>
        </Button>
        <Button variant="secondary" touch class="pg-square" disabled={busy || !moves.last} ariaLabel="Last page" onclick={(e) => click(e, () => pages)}>
          <span aria-hidden="true">»</span>
        </Button>
      </div>
      <!-- Always in the tree so a screen reader hears the text arrive; empty when there is nothing to say. -->
      <span class="hint" id={hintId} role="status" data-testid="pager-hint">{hint}</span>
    {/if}
    {#if position === 'top'}
      <span class="visually-hidden" role="status" aria-live="polite" aria-atomic="true" data-testid="pager-announcer">{announcement}</span>
    {/if}
  </nav>
{/if}

<style>
  .pagination {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-2) var(--sp-3);
    min-width: 0;
    color: var(--fg-secondary);
  }

  .range {
    font-variant-numeric: tabular-nums;
  }

  .controls {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--sp-2);
    min-width: 0;
  }

  .jump {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-2);
    margin: 0;
  }

  .jump-label {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-2);
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
  }

  .of {
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    white-space: nowrap;
  }

  .jump-input {
    box-sizing: border-box;
    min-width: 48px;
    min-height: var(--ctl-md);
    padding: 0 var(--sp-2);
    border: 1px solid var(--input-border);
    border-radius: var(--radius-input);
    background: var(--input-bg);
    color: var(--text);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    font-feature-settings: var(--num);
    text-align: center;
    appearance: none;
    transition: border-color var(--dur-instant) var(--ease), background var(--dur-instant) var(--ease);
  }

  .jump-input:hover:not(:read-only) {
    border-color: var(--text-muted);
  }

  .jump-input:focus-visible {
    border-color: var(--focus-ring);
    outline: 2px solid var(--focus-ring);
    outline-offset: 1px;
  }

  .jump-input[aria-invalid='true'] {
    border-color: var(--danger);
  }

  .jump-input:read-only {
    opacity: var(--opacity-disabled);
    cursor: progress;
  }

  .hint {
    flex-basis: 100%;
    min-height: 0;
    color: var(--sig-danger);
    font-size: var(--fs-label);
    text-align: right;
  }

  .hint:empty {
    display: none;
  }

  /* "Previous" and "Next" are words on a desktop and arrows on a phone; the name is the word either way. */
  .glyph {
    display: none;
  }

  .controls :global(.pg-square) {
    min-width: var(--ctl-md);
  }

  @media (max-width: 767px) {
    .pagination {
      flex-direction: column;
      align-items: stretch;
      /* The controls first (the thing the thumb needs), the range text below them. */
    }

    .range {
      order: 2;
    }

    .controls {
      order: 1;
      flex-wrap: nowrap;
      justify-content: space-between;
      gap: var(--sp-1);
    }

    .hint {
      order: 3;
      text-align: left;
    }

    .word {
      position: absolute;
      width: 1px;
      height: 1px;
      overflow: hidden;
      clip: rect(0, 0, 0, 0);
      white-space: nowrap;
    }

    .glyph {
      display: inline;
      font-size: 1.25em;
    }

    .jump-word {
      position: absolute;
      width: 1px;
      height: 1px;
      overflow: hidden;
      clip: rect(0, 0, 0, 0);
      white-space: nowrap;
    }

    .jump {
      gap: var(--sp-1);
      min-width: 0;
    }

    .jump-input {
      min-width: 0;
      min-height: var(--ctl-touch);
      width: calc(var(--ctl-touch) + var(--sp-2));
    }

    .controls :global(.pg-square),
    .controls :global(.pg-prev),
    .controls :global(.pg-next),
    .controls :global(.pg-go) {
      min-width: var(--ctl-touch);
      padding: 0 var(--sp-1);
    }
  }
</style>
