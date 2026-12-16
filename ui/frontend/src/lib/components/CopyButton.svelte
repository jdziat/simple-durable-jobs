<script lang="ts">
  import { onDestroy } from 'svelte'
  import { icons } from '../icons'
  import { toast } from '../stores/toast.svelte'

  let {
    text,
    label = 'Copy',
    title,
    touch = false,
  }: {
    /** The text, or a function that makes it: it is called at click time, so a big payload is not built on every render. */
    text: string | (() => string)
    /** Accessible name; keep it starting with "Copy". */
    label?: string
    title?: string
    /** 44px target on phones (the default stays compact for dense tables). */
    touch?: boolean
  } = $props()
  let copied = $state(false)
  let timer: ReturnType<typeof setTimeout> | null = null

  onDestroy(() => {
    if (timer) clearTimeout(timer)
  })

  async function copy() {
    try {
      await navigator.clipboard.writeText(typeof text === 'function' ? text() : text)
      copied = true
      toast.push({ kind: 'ok', msg: 'copied' })
      if (timer) clearTimeout(timer)
      timer = setTimeout(() => {
        copied = false
      }, 900)
    } catch (e) {
      toast.push({ kind: 'err', msg: e instanceof Error ? e.message : 'copy failed' })
    }
  }
</script>

<button class="copy-button" class:touch type="button" onclick={copy} aria-label={label} {title}>
  {#if copied}
    <span aria-hidden="true">✓</span>
  {:else}
    <svg viewBox="0 0 24 24" aria-hidden="true"><path d={icons.copy} /></svg>
  {/if}
</button>

<style>
  .copy-button {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    width: 26px;
    height: 26px;
    border: var(--border);
    border-radius: var(--radius-input);
    background: var(--bg-raised);
    color: var(--fg-secondary);
    cursor: pointer;
  }

  .copy-button:hover {
    color: var(--fg-primary);
    border-color: var(--hairline-strong);
  }

  .copy-button:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  @media (max-width: 767px) {
    .copy-button.touch {
      width: var(--ctl-touch);
      height: var(--ctl-touch);
    }
  }

  svg {
    width: 14px;
    height: 14px;
    fill: none;
    stroke: currentColor;
    stroke-width: 2;
    stroke-linecap: round;
    stroke-linejoin: round;
  }

  span {
    color: var(--sig-ok);
    font-family: var(--font-mono);
  }
</style>
