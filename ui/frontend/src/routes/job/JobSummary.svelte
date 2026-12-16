<script lang="ts">
  import { deltaFlash } from '../../lib/actions/deltaFlash'
  import CopyButton from '../../lib/components/CopyButton.svelte'
  import type { JobDetail, Relations } from './jobModel'

  let { job, relations }: { job: JobDetail; relations: Relations | null } = $props()

  let metadataEntries = $derived(Object.entries(job.metadata).sort(([a], [b]) => a.localeCompare(b)))
  let attempts = $derived(`${job.attempt}/${job.maxRetries}`)
</script>

<section class="meta panel" aria-labelledby="meta-h">
  <h2 id="meta-h" class="section-heading">Metadata</h2>
  <div class="meta-item">
    <span class="label">Queue</span>
    {#if relations?.queue}
      <a class="value mono link" href={relations.queue.href} title={`All jobs in queue ${job.queue}`}>{job.queue}</a>
    {:else}
      <span class="value mono">{job.queue || '—'}</span>
    {/if}
  </div>
  {#if job.tenant}
    <div class="meta-item">
      <span class="label">Tenant</span>
      <span class="value mono">{job.tenant}</span>
    </div>
  {/if}
  <div class="meta-item">
    <span class="label">Attempts/Max</span>
    <span class="value mono" use:deltaFlash={attempts}>{attempts}</span>
  </div>
  <div class="meta-item">
    <span class="label">Priority</span>
    <span class="value mono">{job.priority}</span>
  </div>
  <div class="meta-item">
    <span class="label">Worker</span>
    <span class="value mono">{job.worker || '—'}</span>
    {#if job.worker}
      <CopyButton text={job.worker} label="Copy worker" touch />
    {/if}
  </div>
</section>

{#if metadataEntries.length > 0}
<section class="job-metadata panel" aria-labelledby="jobmeta-h">
  <h2 id="jobmeta-h" class="section-heading">Job Metadata</h2>
    <table>
      <tbody>
        {#each metadataEntries as [key, value] (key)}
          <tr>
            <th scope="row">{key}</th>
            <td>{value}</td>
          </tr>
        {/each}
      </tbody>
    </table>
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
  }

  .section-heading {
    margin: 0;
    color: var(--fg-secondary);
    font-size: var(--fs-label);
    font-weight: var(--fw-head);
  }

  .meta-item {
    display: grid;
    grid-template-columns: var(--label-col) minmax(0, 1fr) auto;
    gap: var(--sp-2);
    align-items: center;
    min-width: 0;
  }

  .label {
    color: var(--fg-secondary);
    font-size: var(--fs-micro);
    font-weight: var(--fw-label);
    letter-spacing: var(--tracking-caps);
    text-transform: uppercase;
  }

  .value {
    min-width: 0;
    color: var(--fg-primary);
    font-size: var(--fs-body);
    overflow-wrap: anywhere;
  }

  .mono {
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
  }

  .link {
    /* A 24px-tall pointer target (WCAG 2.5.8) without changing how the value reads. */
    display: inline-flex;
    align-items: center;
    min-height: 24px;
    color: var(--accent-text);
    text-decoration: none;
  }

  .link:hover {
    text-decoration: underline;
  }

  .job-metadata table {
    width: 100%;
    border-collapse: collapse;
  }

  .job-metadata th,
  .job-metadata td {
    padding: var(--sp-2) 0;
    border-bottom: var(--border);
    text-align: left;
    vertical-align: top;
  }

  .job-metadata th {
    width: 38%;
    padding-right: var(--sp-3);
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    font-weight: var(--fw-body);
    overflow-wrap: anywhere;
  }

  .job-metadata td {
    color: var(--fg-primary);
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    overflow-wrap: anywhere;
  }

  :global(.job-detail .flash) {
    animation: cellFlash var(--dur-quick) var(--ease) 1;
  }

  @keyframes cellFlash {
    from { background: var(--accent-ring); }
    to { background: transparent; }
  }

  @media (max-width: 720px) {
    .meta-item {
      grid-template-columns: minmax(0, 1fr) auto;
    }

    .label {
      grid-column: 1 / -1;
    }
  }
</style>
