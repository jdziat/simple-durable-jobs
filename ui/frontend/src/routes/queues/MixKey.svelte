<script lang="ts">
  import { MIX_KEY } from '../../lib/queuesModel'
  import { statusToken } from '../../lib/status'
</script>

<!-- The key to the Mix bar: each status with its swatch and, for failure, its pattern, in words. A bar's own
     name lists its counts, so this is for reading the colours, not for the numbers. -->
<details class="mix-key">
  <summary>Mix key</summary>
  <ul>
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
    margin-left: auto;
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
