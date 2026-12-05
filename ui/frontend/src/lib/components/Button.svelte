<script lang="ts">
  import type { Snippet } from 'svelte'
  import { icons, type IconName } from '../icons'

  let {
    variant = 'secondary',
    size = 'md',
    icon,
    loading = false,
    disabled = false,
    touch = false,
    class: className = '',
    onclick,
    describedby,
    title,
    ariaLabel,
    children,
  }: {
    variant?: 'primary' | 'secondary' | 'ghost' | 'destructive'
    size?: 'sm' | 'md'
    icon?: IconName
    loading?: boolean
    disabled?: boolean
    /** 44px tall on phones (a pointer target), whatever the size. */
    touch?: boolean
    class?: string
    onclick?: (event: MouseEvent) => void
    /** id of the element that explains this button (e.g. why it is disabled). */
    describedby?: string
    title?: string
    /** Accessible name when the visible word is shorter than what the button acts on ("Pause" for "Pause queue emails"). Must start with the visible text. */
    ariaLabel?: string
    children?: Snippet
  } = $props()
</script>

<button
  class={`btn ${variant} ${size} ${className}`}
  class:touch
  type="button"
  disabled={disabled || loading}
  aria-busy={loading}
  aria-describedby={describedby}
  aria-label={ariaLabel}
  {title}
  {onclick}
>
  {#if loading}
    <span class="spinner" aria-hidden="true"></span>
  {:else if icon}
    <svg viewBox="0 0 24 24" aria-hidden="true"><path d={icons[icon]} /></svg>
  {/if}
  <span>{@render children?.()}</span>
</button>

<style>
  .btn {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: var(--sp-2);
    min-width: 0;
    border: var(--border);
    border-radius: var(--radius-input);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    font-weight: var(--fw-label);
    font-feature-settings: var(--num);
    line-height: 1;
    white-space: nowrap;
    cursor: pointer;
    transition: background var(--dur-instant) var(--ease), border-color var(--dur-instant) var(--ease), color var(--dur-instant) var(--ease), opacity var(--dur-instant) var(--ease), transform var(--dur-instant) var(--ease), box-shadow var(--dur-instant) var(--ease);
  }

  .md {
    min-height: var(--ctl-md);
    padding: 0 var(--sp-3);
  }

  .sm {
    min-height: var(--ctl-sm);
    padding: 0 var(--sp-2);
  }

  @media (max-width: 767px) {
    .touch {
      min-height: var(--ctl-touch);
    }
  }

  .primary {
    border-color: var(--accent);
    background: var(--accent);
    color: var(--on-accent);
  }

  /* Secondary: bordered, filled surface. Ghost: flat until hovered. */
  .secondary {
    border-color: var(--hairline-strong);
    background: var(--bg-raised);
    color: var(--fg-primary);
  }

  .ghost {
    border-color: transparent;
    background: transparent;
    color: var(--fg-secondary);
  }

  .destructive {
    border-color: var(--sig-danger);
    background: var(--sig-danger-bg);
    color: var(--sig-danger);
  }

  /* Hover/active: shift the surface, never the text colour of a filled variant.
     Primary mixes toward --fg-primary (lighter in dark, darker in light) so
     --on-accent keeps contrast; scripts/contrast-check.mjs reads these mixes. */
  .primary:hover:not(:disabled) {
    background: var(--accent-hover);
  }

  .secondary:hover:not(:disabled) {
    border-color: var(--fg-muted);
    background: var(--bg-sunken);
    color: var(--fg-primary);
  }

  .ghost:hover:not(:disabled) {
    background: var(--bg-sunken);
    color: var(--fg-primary);
  }

  /* Destructive steps deepen the red tint and add a 1px inner edge; the label
     lightens/darkens toward --fg-primary so it keeps >= 4.5:1 on the deeper tint. */
  .destructive:hover:not(:disabled) {
    background: color-mix(in srgb, var(--sig-danger-bg) 80%, var(--sig-danger));
    color: color-mix(in srgb, var(--sig-danger) 60%, var(--fg-primary));
    box-shadow: inset 0 0 0 1px var(--sig-danger);
  }

  /* Active (pressed). */
  .primary:active:not(:disabled) {
    background: var(--accent-active);
  }

  .btn:active:not(:disabled) {
    transform: translateY(1px);
  }

  .secondary:active:not(:disabled),
  .ghost:active:not(:disabled) {
    background: var(--hairline);
    color: var(--fg-primary);
  }

  .destructive:active:not(:disabled) {
    background: color-mix(in srgb, var(--sig-danger-bg) 60%, var(--sig-danger));
    color: color-mix(in srgb, var(--sig-danger) 30%, var(--fg-primary));
    box-shadow: inset 0 0 0 1px var(--sig-danger);
  }

  .btn:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  .btn:disabled {
    cursor: not-allowed;
    opacity: var(--opacity-disabled);
  }

  /* aria-busy is loading: not-allowed would read as "forbidden", not "working". */
  .btn[aria-busy="true"]:disabled {
    cursor: progress;
    opacity: 0.85;
  }

  svg {
    width: var(--icon-sm);
    height: var(--icon-sm);
    fill: none;
    stroke: currentColor;
    stroke-width: 2;
    stroke-linecap: round;
    stroke-linejoin: round;
  }

  .spinner {
    width: 14px;
    height: 14px;
    border: 2px solid currentColor;
    border-right-color: transparent;
    border-radius: var(--radius-round);
    animation: spin var(--dur-settle) linear infinite;
  }

  /* Under prefers-reduced-motion the global rule stops this; the ring stays
     visible and aria-busy carries the state. */
  @keyframes spin {
    to { transform: rotate(360deg); }
  }
</style>
