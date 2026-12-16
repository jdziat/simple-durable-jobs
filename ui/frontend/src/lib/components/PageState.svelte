<script lang="ts">
  import type { Snippet } from 'svelte'
  import { icons, type IconName } from '../icons'

  // A whole page that has nothing to show, said once: an icon, one line, and what to do next.
  // "Not there" (search) and "could not load" (alert) are different states with different icons.
  let {
    icon,
    line,
    kind,
    children,
  }: {
    icon: IconName
    line: string
    /** 'missing' or 'failed': the e2e hooks, and the role (a failure is announced, a missing id is not an alarm). */
    kind: 'missing' | 'failed'
    children?: Snippet
  } = $props()
</script>

<div class="empty page-state" class:failed={kind === 'failed'} data-kind={kind} role={kind === 'failed' ? 'alert' : 'status'}>
  <svg viewBox="0 0 24 24" aria-hidden="true"><path d={icons[icon]} /></svg>
  <p class="line">{line}</p>
  {#if children}<div class="next">{@render children()}</div>{/if}
</div>

<style>
  .page-state {
    display: grid;
    justify-items: center;
    gap: var(--sp-3);
    padding: var(--sp-8) var(--sp-4);
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    color: var(--fg-secondary);
    text-align: center;
    box-shadow: inset 0 1px 0 var(--inset-sheen);
  }

  .page-state.failed {
    border-color: color-mix(in srgb, var(--sig-warn) 55%, var(--hairline));
  }

  svg {
    width: var(--sp-8);
    height: var(--sp-8);
    fill: none;
    stroke: currentColor;
    stroke-width: 1.5;
    stroke-linecap: round;
    stroke-linejoin: round;
  }

  .failed svg {
    color: var(--sig-warn);
  }

  .line {
    margin: 0;
    max-width: 60ch;
    color: var(--fg-primary);
    font-size: var(--fs-emph);
  }

  .next {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: center;
    gap: var(--sp-3);
  }
</style>
