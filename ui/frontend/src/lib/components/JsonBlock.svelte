<script lang="ts">
  import { formatBytes, hardEnd, nextWindowEnd, WINDOW_CHARS, WINDOW_LINES, type PayloadView } from '../payload'

  let {
    payload,
    label,
    tone = 'plain',
    empty = '—',
    class: className = '',
  }: {
    payload: PayloadView
    /** Names the block for assistive tech ("Arguments"). */
    label: string
    /** 'error' colours only the first line (the cause); the rest stays neutral. */
    tone?: 'plain' | 'error'
    /** Shown when there is nothing to show. */
    empty?: string
    class?: string
  } = $props()

  // Expanding renders one window of lines at a time (never the whole payload), up to a hard cap.
  let end = $state(0)
  let open = $derived(end > 0)
  let uid = $props.id()

  let cap = $derived(hardEnd(payload.text))
  let capped = $derived(cap < payload.text.length)
  let more = $derived(open && end < cap)
  let shown = $derived(open ? payload.text.slice(0, end) : payload.hasMore ? `${payload.preview}\n…` : payload.preview)
  // Lines on screen, counted from the text actually shown (end is the end of a line).
  let shownLines = $derived(open ? payload.text.slice(0, end).split('\n').length : 0)
  let remaining = $derived(Math.max(0, payload.lines - shownLines))
  let nl = $derived(shown.indexOf('\n'))
  let cause = $derived(tone === 'error' ? (nl === -1 ? shown : shown.slice(0, nl)) : '')
  let rest = $derived(tone === 'error' ? (nl === -1 ? '' : shown.slice(nl)) : '')

  function expand() {
    end = nextWindowEnd(payload.text, 0, WINDOW_LINES, WINDOW_CHARS, cap)
  }

  function next() {
    end = nextWindowEnd(payload.text, end, WINDOW_LINES, WINDOW_CHARS, cap)
  }

  function download() {
    try {
      const ext = payload.copyKind === 'base64' ? 'b64.txt' : payload.kind === 'json' ? 'json' : 'txt'
      const url = URL.createObjectURL(new Blob([payload.copy()], { type: 'text/plain' }))
      const a = document.createElement('a')
      a.href = url
      a.download = `${label.toLowerCase().replace(/[^a-z0-9]+/g, '-')}.${ext}`
      a.click()
      setTimeout(() => URL.revokeObjectURL(url), 1000)
    } catch {
      // A blocked download leaves Copy as the way out.
    }
  }

  let moreLabel = $derived(`Show all (${payload.lines.toLocaleString()} ${payload.lines === 1 ? 'line' : 'lines'}, ${formatBytes(payload.bytes)})`)
</script>

<div class={`json-block ${className}`}>
  {#if payload.notice}
    <p class="notice" role="note">{payload.notice}</p>
  {/if}
  {#if payload.kind === 'empty'}
    <pre aria-label={label}>{empty}</pre>
  {:else}
    <!-- Text only: a payload that contains markup is shown, never rendered. -->
    <!-- svelte-ignore a11y_no_noninteractive_tabindex -->
    <pre id={`${uid}-pre`} class:error={tone === 'error'} class:open aria-label={label} tabindex={open ? 0 : undefined}>{#if tone === 'error'}<span class="cause">{cause}</span>{rest}{:else}{shown}{/if}</pre>
    <div class="actions">
      {#if payload.hasMore && !open}
        <button type="button" class="more" aria-expanded="false" aria-controls={`${uid}-pre`} onclick={expand}>{moreLabel}</button>
      {/if}
      {#if more}
        <button type="button" class="more" aria-controls={`${uid}-pre`} onclick={next}>Show next {WINDOW_LINES.toLocaleString()} lines ({remaining.toLocaleString()} more)</button>
      {/if}
      {#if open}
        <button type="button" class="more" aria-expanded="true" aria-controls={`${uid}-pre`} onclick={() => { end = 0 }}>Show less</button>
      {/if}
      {#if payload.hasMore}
        <button type="button" class="more" onclick={download}>Download full</button>
      {/if}
    </div>
    {#if open && capped && !more}
      <p class="cut" role="note">Showing the first {shownLines.toLocaleString()} lines of {payload.lines.toLocaleString()} ({formatBytes(payload.bytes)}). Copy and Download take the whole text.</p>
    {/if}
  {/if}
</div>

<style>
  .json-block {
    display: grid;
    gap: var(--sp-2);
    min-width: 0;
  }

  pre {
    margin: 0;
    padding: var(--sp-3);
    border: var(--border);
    border-radius: var(--radius-input);
    background: var(--bg-sunken);
    color: var(--fg-primary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    font-feature-settings: var(--num);
    line-height: var(--lh-prose);
    overflow-wrap: anywhere;
    white-space: pre-wrap;
  }

  /* A long payload scrolls inside its box instead of pushing the page down. */
  pre.open {
    max-height: 60vh;
    overflow: auto;
  }

  /* The first line is the cause and carries the colour; the trace under it is neutral. */
  .cause {
    color: var(--sig-danger);
    font-weight: var(--fw-label);
  }

  .notice {
    margin: 0;
    padding: var(--sp-1) var(--sp-3);
    border-left: var(--sp-1) solid var(--sig-warn);
    background: color-mix(in srgb, var(--sig-warn) 10%, var(--bg-raised));
    color: var(--fg-primary);
    font-size: var(--fs-label);
  }

  .actions {
    display: flex;
    flex-wrap: wrap;
    gap: var(--sp-2);
  }

  .actions:empty {
    display: none;
  }

  .more {
    min-height: var(--ctl-sm);
    padding: 0 var(--sp-3);
    border: var(--border);
    border-radius: var(--radius-input);
    background: var(--bg-raised);
    color: var(--accent-text);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    cursor: pointer;
  }

  .more:hover {
    border-color: var(--hairline-strong);
    background: var(--bg-sunken);
  }

  .more:focus-visible,
  pre:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  .cut {
    margin: 0;
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  @media (max-width: 767px) {
    .more {
      min-height: var(--ctl-touch);
    }
  }
</style>
