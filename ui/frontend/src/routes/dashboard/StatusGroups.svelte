<script lang="ts">
  import { deltaFlash } from '../../lib/actions/deltaFlash'
  import { statusGroups } from '../../lib/dashboardModel'
  import type { StatsSnapshot } from '../../lib/stores/stats.svelte'

  let { snapshot }: { snapshot: StatsSnapshot } = $props()

  let groups = $derived(statusGroups(snapshot))
</script>

<!-- Every status the stats count, grouped by what to do about it. Each cell opens the Jobs list on that status. -->
<section class="stats-grid" aria-label="Jobs by status">
  {#each groups as group (group.id)}
    <div class="group" role="group" aria-label={group.label} data-group={group.id}>
      <span class="group-label">{group.label}</span>
      <div class="cells">
        {#each group.cells as cell (cell.id)}
          <a
            class="stat-cell"
            class:quiet={cell.quiet}
            class:danger={cell.danger}
            href={cell.href}
            aria-label={`${cell.count.toLocaleString('en-US')} ${cell.label.toLowerCase()}. Show ${cell.label.toLowerCase()} jobs`}
          >
            <span class="stat-label">{cell.label}</span>
            <span class="stat-value" use:deltaFlash={cell.count}>{cell.count.toLocaleString('en-US')}</span>
          </a>
        {/each}
      </div>
    </div>
  {/each}
</section>

<style>
  .stats-grid {
    display: flex;
    flex-wrap: wrap;
    gap: var(--sp-3) var(--sp-6);
    padding: var(--sp-3) var(--sp-4);
    border: var(--border);
    border-radius: var(--radius-panel);
    background: var(--bg-raised);
    box-shadow: inset 0 1px 0 var(--inset-sheen);
  }

  .group {
    display: grid;
    gap: var(--sp-1);
    min-width: 0;
  }

  .group-label {
    color: var(--fg-secondary);
    font-size: var(--fs-micro);
    letter-spacing: var(--tracking-caps);
    text-transform: uppercase;
  }

  .cells {
    display: flex;
    flex-wrap: wrap;
    gap: var(--sp-1) var(--sp-2);
  }

  .stat-cell {
    display: inline-flex;
    gap: var(--sp-2);
    min-height: var(--ctl-md);
    padding: var(--sp-1) var(--sp-2);
    border: 1px solid transparent;
    border-radius: var(--radius-input);
    color: var(--fg-primary);
    text-decoration: none;
    align-items: center;
  }

  .stat-cell:hover {
    border-color: var(--hairline-strong);
    background: var(--bg-sunken);
  }

  .stat-cell:focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: 1px;
  }

  .stat-label {
    color: var(--fg-secondary);
    font-size: var(--fs-label);
  }

  .stat-value {
    font-family: var(--font-mono);
    font-size: var(--fs-emph);
    font-feature-settings: var(--num);
    font-weight: var(--fw-head);
  }

  /* Zeros step back so a real count is the thing the eye finds. */
  .stat-cell.quiet .stat-value {
    color: var(--fg-secondary);
    font-size: var(--fs-label);
    font-weight: var(--fw-body);
  }

  .stat-cell.quiet .stat-label {
    color: var(--fg-muted);
  }

  .stat-cell.danger .stat-value,
  .stat-cell.danger .stat-label {
    color: var(--sig-danger);
  }

  .stat-value:global(.flash) {
    background: var(--sig-info-bg);
    color: var(--accent);
  }

  /* 375: two across, each group's label above its cells; 44px targets. */
  @media (max-width: 639px) {
    .stats-grid {
      display: grid;
      grid-template-columns: repeat(2, minmax(0, 1fr));
      gap: var(--sp-2) var(--sp-3);
      padding: var(--sp-2) var(--sp-3);
    }

    .group[data-group='flight'] {
      grid-column: 1 / -1;
    }

    .cells {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(0, 1fr));
      gap: var(--sp-1);
    }

    .group[data-group='flight'] .cells {
      grid-template-columns: repeat(3, minmax(0, 1fr));
    }

    .stat-cell {
      justify-content: space-between;
      min-height: var(--ctl-touch);
    }
  }
</style>
