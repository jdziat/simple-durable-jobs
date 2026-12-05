<script lang="ts">
  import Button from './Button.svelte'
  import PageState from './PageState.svelte'
  import { failureLine, type Noun } from '../loadError'

  // A route that failed before it had anything to show: one plain line, Reload, and the raw text under Details.
  let { raw, noun, onReload }: { raw: string; noun: Noun; onReload: () => void } = $props()
</script>

<PageState icon="alert" kind="failed" line={failureLine(raw, noun)}>
  <Button variant="primary" size="sm" touch onclick={onReload}>Reload</Button>
  {#if raw}
    <details class="error-details">
      <summary>Details</summary>
      <pre>{raw}</pre>
    </details>
  {/if}
</PageState>

<style>
  .error-details {
    text-align: left;
  }

  .error-details pre {
    margin-top: var(--sp-2);
    padding: var(--sp-3);
    border: var(--border);
    border-radius: var(--radius-input);
    background: var(--bg-sunken);
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    overflow-wrap: anywhere;
    white-space: pre-wrap;
  }

  .error-details summary {
    min-height: var(--ctl-sm);
    color: var(--fg-secondary);
    cursor: pointer;
  }

  .error-details summary:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  @media (max-width: 767px) {
    .error-details summary {
      display: flex;
      align-items: center;
      min-height: var(--ctl-touch);
    }
  }
</style>
