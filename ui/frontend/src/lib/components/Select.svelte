<script lang="ts">
  type Option = string | { value: string; label: string; title?: string }
  let {
    value = $bindable(''),
    options,
    disabled = false,
    invalid = false,
    id,
    name,
    label,
    class: className = '',
    onchange,
  }: {
    value?: string
    options: Option[]
    disabled?: boolean
    invalid?: boolean
    id?: string
    name?: string
    /** Accessible name when there is no visible <label>. */
    label?: string
    class?: string
    onchange?: (event: Event) => void
  } = $props()

  let normalized = $derived(options.map((o): { value: string; label: string; title?: string } => typeof o === 'string' ? { value: o, label: o } : o))
</script>

<select
  class={`field ${className}`}
  {id}
  {name}
  {disabled}
  aria-label={label}
  aria-invalid={invalid ? 'true' : undefined}
  bind:value
  {onchange}
>
  {#each normalized as option (option.value)}
    <option value={option.value} title={'title' in option ? option.title : undefined}>{option.label}</option>
  {/each}
</select>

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
    cursor: pointer;
    appearance: none;
    padding-right: calc(var(--sp-3) + 18px);
    background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='%236B7690' stroke-width='2.5' stroke-linecap='round' stroke-linejoin='round'%3E%3Cpath d='m6 9 6 6 6-6'/%3E%3C/svg%3E");
    background-repeat: no-repeat;
    background-position: right var(--sp-2) center;
    background-size: 14px 14px;
    transition: border-color var(--dur-instant) var(--ease), background var(--dur-instant) var(--ease);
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
