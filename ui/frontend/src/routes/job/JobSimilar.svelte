<script lang="ts">
  import { similarView } from './jobModel'

  // The pivot "what else failed like this": straight under the Last Error card, where the question comes up.
  let { type, count, failed }: { type: string; count: number | null; failed: boolean } = $props()

  let view = $derived(similarView(type, count, failed))
</script>

{#if view}
  <p class="similar" data-testid="similar">
    <span class="label">Same type</span>
    {#if view.kind === 'link'}
      <a href={view.href}>{view.label}</a>
    {:else}
      <span class="none">{view.text}</span>
    {/if}
  </p>
{/if}

<style>
  .similar {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: var(--sp-1) var(--sp-3);
    min-width: 0;
    min-height: 24px;
    margin: 0;
    padding: 0 var(--sp-1);
    font-size: var(--fs-body);
  }

  .label {
    color: var(--fg-secondary);
    font-size: var(--fs-label);
    font-weight: var(--fw-label);
    letter-spacing: var(--tracking-caps);
    text-transform: uppercase;
  }

  a,
  .none {
    min-width: 0;
    overflow-wrap: anywhere;
  }

  a {
    display: inline-flex;
    align-items: center;
    min-height: 24px;
    color: var(--accent-text);
    text-decoration: none;
  }

  a:hover {
    text-decoration: underline;
  }

  a:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 2px;
  }

  .none {
    color: var(--fg-secondary);
  }
</style>
