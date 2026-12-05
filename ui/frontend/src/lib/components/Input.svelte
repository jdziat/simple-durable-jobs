<script lang="ts">
  let {
    value = $bindable(''),
    type = 'text',
    placeholder = '',
    disabled = false,
    invalid = false,
    id,
    name,
    label,
    class: className = '',
    title,
    oninput,
  }: {
    value?: string
    type?: 'text' | 'search' | 'number' | 'email' | 'url'
    placeholder?: string
    disabled?: boolean
    invalid?: boolean
    id?: string
    name?: string
    /** Accessible name when there is no visible <label>. */
    label?: string
    class?: string
    /** Tooltip (the full description when the placeholder is short). */
    title?: string
    oninput?: (event: Event) => void
  } = $props()
</script>

<input
  class={`field ${className}`}
  {type}
  {id}
  {name}
  {placeholder}
  {disabled}
  aria-label={label}
  {title}
  aria-invalid={invalid ? 'true' : undefined}
  bind:value
  {oninput}
/>

<style>
  .field {
    box-sizing: border-box;
    min-width: 0;
    min-height: var(--ctl-md);
    padding: 0 var(--sp-3);
    border: 1px solid var(--input-border);
    border-radius: var(--radius-input);
    background: var(--input-bg);
    color: var(--text);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    appearance: none;
    transition: border-color var(--dur-instant) var(--ease), background var(--dur-instant) var(--ease);
  }

  .field::placeholder {
    color: var(--placeholder);
    opacity: 1;
  }

  .field:hover:not(:disabled) {
    border-color: var(--text-muted);
  }

  .field:focus-visible {
    border-color: var(--focus-ring);
    outline: 2px solid var(--focus-ring);
    outline-offset: 1px;
  }

  .field[aria-invalid="true"] {
    border-color: var(--danger);
  }

  .field:disabled {
    cursor: not-allowed;
    opacity: var(--opacity-disabled);
  }

  @media (pointer: coarse) {
    .field {
      min-height: var(--ctl-touch);
    }
  }
</style>
