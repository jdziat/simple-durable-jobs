<script lang="ts">
  type Option = string | { value: string; label: string }
  let {
    options,
    value,
    onChange,
    disabled = false,
    label,
  }: {
    options: Option[]
    value: string
    onChange: (value: string) => void
    disabled?: boolean
    /** Accessible name of the group ("Throughput period"). */
    label?: string
  } = $props()

  let buttons = $state<HTMLButtonElement[]>([])
  let normalized = $derived(options.map(option => typeof option === 'string' ? { value: option, label: option } : option))

  function select(next: string) {
    if (disabled) return
    onChange(next)
  }

  function move(delta: number) {
    if (disabled) return
    const index = normalized.findIndex(option => option.value === value)
    const next = (index + delta + normalized.length) % normalized.length
    select(normalized[next].value)
    buttons[next]?.focus()
  }
</script>

<div class="segmented-control period-selector" role="radiogroup" aria-label={label}>
  {#each normalized as option, index}
    <button
      bind:this={buttons[index]}
      type="button"
      role="radio"
      {disabled}
      aria-checked={value === option.value}
      class:active={value === option.value}
      tabindex={!disabled && value === option.value ? 0 : -1}
      onclick={() => select(option.value)}
      onkeydown={(event) => {
        if (disabled) return
        if (event.key === 'ArrowRight' || event.key === 'ArrowDown') {
          event.preventDefault()
          move(1)
        } else if (event.key === 'ArrowLeft' || event.key === 'ArrowUp') {
          event.preventDefault()
          move(-1)
        } else if (event.key === 'Enter' || event.key === ' ') {
          event.preventDefault()
          select(option.value)
        }
      }}
    >
      {option.label}
    </button>
  {/each}
</div>

<style>
  .segmented-control {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-1);
    padding: var(--sp-1);
    border: var(--border);
    border-radius: var(--radius-input);
    background: var(--bg-sunken);
  }

  button {
    min-height: var(--ctl-md);
    padding: 0 var(--sp-3);
    border: 0;
    border-radius: var(--radius-chip);
    background: transparent;
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    font-feature-settings: var(--num);
    cursor: pointer;
    transition: background var(--dur-instant) var(--ease), color var(--dur-instant) var(--ease);
  }

  /* 32px desktop; 44px touch target on coarse pointers. */
  @media (pointer: coarse) {
    button {
      min-height: var(--ctl-touch);
    }
  }

  button:hover:not(:disabled) {
    color: var(--fg-primary);
    background: var(--hairline);
  }

  button:active:not(:disabled) {
    background: var(--hairline-strong);
  }

  button:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: -2px;
  }

  button:disabled {
    cursor: not-allowed;
    opacity: var(--opacity-disabled);
  }

  button.active {
    color: var(--fg-primary);
    background: var(--bg-raised);
    box-shadow: inset 0 1px 0 var(--inset-sheen);
  }

  button.active:hover:not(:disabled) {
    background: var(--bg-raised);
  }
</style>
