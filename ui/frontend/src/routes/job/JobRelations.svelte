<script lang="ts">
  import { shortId } from '../../lib/pageTitle'
  import type { Relations } from './jobModel'

  let { relations }: { relations: Relations } = $props()

  let any = $derived(!!(relations.parent || relations.root || relations.fanOutChild || relations.ownFanOuts.length > 0 || relations.workflow || relations.similarFailed))
</script>

<!-- Only what is not already on the page: the queue and tenant are in Metadata, the id is in the header. -->
{#if any}
  <section class="relations panel" aria-labelledby="rel-h">
    <h2 id="rel-h">Related</h2>
    <ul>
      {#if relations.parent}
        <li><span class="label">{relations.parent.label}</span><a class="mono" href={relations.parent.href} title={relations.parent.id}>{shortId(relations.parent.id ?? '')}</a></li>
      {/if}
      {#if relations.root}
        <li><span class="label">{relations.root.label}</span><a class="mono" href={relations.root.href} title={relations.root.id}>{shortId(relations.root.id ?? '')}</a></li>
      {/if}
      {#if relations.fanOutChild}
        <li><span class="label">Fan-out</span><span>{relations.fanOutChild}</span></li>
      {/if}
      {#each relations.ownFanOuts as own (own.fanOut.id)}
        <li><span class="label">Fan-out</span><span class="mono">{own.label}</span></li>
      {/each}
      {#if relations.workflow}
        <li><span class="label">Workflow</span><a href={relations.workflow.href}>{relations.workflow.label}</a></li>
      {/if}
      {#if relations.similarFailed}
        <li>
          <span class="label">Same type</span>
          <a class="similar" href={relations.similarFailed.href}>{relations.similarFailed.label}</a>
        </li>
      {/if}
    </ul>
  </section>
{/if}

<style>
  .panel {
    display: grid;
    gap: var(--sp-3);
    padding: var(--sp-4);
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    box-shadow: inset 0 1px 0 var(--inset-sheen);
    min-width: 0;
  }

  h2 {
    margin: 0;
    color: var(--fg-secondary);
    font-size: var(--fs-label);
    font-weight: var(--fw-head);
  }

  ul {
    display: grid;
    gap: var(--sp-1);
    margin: 0;
    padding: 0;
    list-style: none;
  }

  li {
    display: grid;
    grid-template-columns: var(--label-col) minmax(0, 1fr);
    gap: var(--sp-2);
    align-items: center;
    min-height: var(--ctl-md);
    min-width: 0;
    overflow-wrap: anywhere;
  }

  .label {
    color: var(--fg-secondary);
    font-size: var(--fs-micro);
    font-weight: var(--fw-label);
    letter-spacing: var(--tracking-caps);
    text-transform: uppercase;
  }

  a {
    display: inline-flex;
    align-items: center;
    justify-self: start;
    min-height: var(--ctl-md);
    color: var(--accent-text);
    text-decoration: none;
  }

  a:hover {
    text-decoration: underline;
  }

  .mono {
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
  }

  @media (max-width: 767px) {
    li {
      grid-template-columns: 1fr;
      gap: 0;
    }

    a {
      min-height: var(--ctl-touch);
    }
  }
</style>
