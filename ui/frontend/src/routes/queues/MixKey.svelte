<script lang="ts">
  import { MIX_KEY } from '../../lib/queuesModel'
  import { statusToken } from '../../lib/status'

  // `inline`: the key sits in the Mix column header, as a small control right beside the word it explains. Its list
  // is fixed-positioned from the summary (the table's scroll box would clip an absolute one) and closes on scroll.
  let { inline = false }: { inline?: boolean } = $props()

  let at = $state({ top: 0, left: 0 })
  let el = $state<HTMLDetailsElement>()

  function place() {
    const box = el?.querySelector('summary')?.getBoundingClientRect()
    if (box) at = { top: box.bottom + 4, left: Math.max(8, Math.min(box.left, window.innerWidth - 200)) }
  }

  function ontoggle() {
    if (!el?.open) return
    place()
    const close = () => { if (el) el.open = false }
    window.addEventListener('scroll', close, { capture: true, once: true })
    window.addEventListener('resize', close, { once: true })
  }
</script>

<!-- The key to the Mix bar: each status with its swatch and, for failure, its pattern, in words. A bar's own
     name lists its counts, so this is for reading the colours, not for the numbers. -->
<details class="mix-key" class:inline bind:this={el} {ontoggle}>
  <summary>{inline ? 'Key' : 'Mix key'}</summary>
  <ul style={inline ? `position: fixed; top: ${at.top}px; left: ${at.left}px; right: auto;` : undefined}>
    {#each MIX_KEY as item (item.id)}
      <li>
        <span class="swatch" class:hatch={item.pattern === 'hatched'} style:background={statusToken(item.id).color} aria-hidden="true"></span>
        <span>{item.label}</span>
        {#if item.pattern === 'hatched'}<span class="pattern">hatched</span>{/if}
      </li>
    {/each}
  </ul>
</details>

<style>
  .mix-key {
    position: relative;
  }

  .mix-key.inline {
    display: inline-block;
    margin-left: var(--sp-2);
    vertical-align: middle;
    text-transform: none;
    letter-spacing: normal;
  }

  .inline summary {
    min-height: 24px;
    padding: 0 var(--sp-2);
  }

  summary {
    display: inline-flex;
    align-items: center;
    min-height: var(--ctl-md);
    padding: 0 var(--sp-3);
    border: var(--border);
    border-radius: var(--radius-input);
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    cursor: pointer;
    list-style: none;
  }

  summary::-webkit-details-marker {
    display: none;
  }

  summary:hover {
    color: var(--fg-primary);
  }

  summary:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  ul {
    position: absolute;
    right: 0;
    z-index: 30;
    display: grid;
    gap: var(--sp-1);
    min-width: 168px;
    margin: var(--sp-1) 0 0;
    padding: var(--sp-2) var(--sp-3);
    border: var(--border-strong);
    border-radius: var(--radius-input);
    background: var(--bg-raised);
    box-shadow: var(--shadow-overlay);
    list-style: none;
  }

  li {
    display: flex;
    align-items: center;
    gap: var(--sp-2);
    font-size: var(--fs-label);
  }

  .swatch {
    width: 24px;
    height: 8px;
    border-radius: var(--radius-chip);
  }

  .swatch.hatch {
    background-image: repeating-linear-gradient(135deg, transparent 0 3px, color-mix(in srgb, var(--bg-base) 55%, transparent) 3px 5px);
  }

  .pattern {
    color: var(--fg-secondary);
  }

  @media (max-width: 639px) {
    summary {
      min-height: var(--ctl-touch);
    }
  }
</style>
