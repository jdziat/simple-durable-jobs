<script lang="ts">
  import { onMount } from 'svelte'
  import BreakMark from '../../lib/components/BreakMark.svelte'
  import StatusGlyph from '../../lib/components/StatusGlyph.svelte'
  import { statusToken } from '../../lib/status'
  import { createClock } from '../../lib/stores/clock.svelte'
  import { lifecycleOf } from './lifecycle'
  import type { JobDetail } from './jobModel'

  let { job }: { job: JobDetail } = $props()

  // ONE reading of the clock drives every figure on the card, so "Created 10m10s ago" and
  // "Wait 10m10s" can never differ by a second. It ticks only while something on the card is open.
  const clock = createClock(1000)
  let lc = $derived(lifecycleOf(job, clock.now))
  let role = $derived(statusToken(lc.end.status).role)
  let live = $derived(lc.end.open)

  $effect(() => {
    if (live) clock.start()
    else {
      clock.stop()
      clock.tick()
    }
  })
  onMount(() => () => clock.stop())

  // The state word is its own element ("running"), the rest is plain text after it.
  let word = $derived(lc.end.caption.split(' ')[0].toLowerCase())
  let rest = $derived(lc.end.caption.slice(lc.end.caption.split(' ')[0].length))
</script>

<!-- The job's own view of time: created, waited, ran, ended. The sentence is the text alternative. -->
<section class="timestamps panel" aria-labelledby="life-h" role="group">
  <h2 id="life-h" class="visually-hidden">Lifecycle</h2>
  <p class="visually-hidden">{lc.text}</p>

  <!-- The bar is in proportion. A segment too short to see is drawn at a minimum width and carries a break. -->
  <div class="bar" aria-hidden="true">
    {#if lc.waitShare > 0}
      <div
        class="fill wait"
        class:open={lc.waitOpen}
        class:tiny={lc.waitTiny}
        style:flex={`${lc.waitShare} 1 0`}
        title={lc.waitTiny ? `Not to scale: the wait (${lc.waitText}) is too short to draw to scale` : undefined}
      >{#if lc.waitTiny}<BreakMark size={12} />{/if}</div>
    {/if}
    {#if lc.runShare > 0}
      <div
        class={`fill run role-${role}`}
        class:open={lc.runOpen}
        class:tiny={lc.runTiny}
        style:flex={`${lc.runShare} 1 0`}
        title={lc.runTiny ? `Not to scale: the run (${lc.runText}) is too short to draw to scale` : undefined}
      >{#if lc.runTiny}<BreakMark size={12} />{/if}</div>
    {/if}
  </div>

  <div class="durations">
    {#if lc.waitMs !== null}
      <div class="duration-row">
        <span class="label">Wait</span>
        <span class="value">{lc.waitText}</span>
      </div>
    {/if}
    {#if lc.runMs !== null || lc.runUnknown}
      <div class="duration-row">
        <span class="label">Run</span>
        <span class="value" title={lc.runUnknown ? 'The server did not record when this job ended' : undefined}>{lc.runText}</span>
      </div>
    {/if}
  </div>

  <div class="stages">
    <div class="stage">
      <span class="label">Created</span>
      {#if lc.created}
        <span class="value">{lc.created.ago}</span>
        <span class="at">{lc.created.at}</span>
      {:else}
        <span class="value muted">—</span>
      {/if}
    </div>
    <div class="stage mid">
      <span class="label">Started</span>
      {#if lc.started}
        <span class="value">{lc.started.ago}</span>
        <span class="at">{lc.started.at}</span>
      {:else}
        <span class="value muted">not yet</span>
      {/if}
    </div>
    <div class="stage end">
      <span class="label end-label"><StatusGlyph status={lc.end.status} />{lc.end.open ? 'Now' : lc.end.label}</span>
      {#if lc.end.open}
        <span class="value"><span class="running-indicator">{word}</span>{rest}</span>
      {:else if lc.end.at}
        <span class="value">{lc.end.at.ago}</span>
        <span class="at">{lc.end.at.at}</span>
      {:else}
        <span class="value muted" title="The server did not record when this job ended">not recorded</span>
      {/if}
    </div>
  </div>
</section>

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

  .bar {
    display: flex;
    gap: var(--sp-1);
    min-width: 0;
  }

  /* Proportional; a segment never narrower than 6px, and the break says when that is not to scale. */
  .fill {
    display: flex;
    align-items: center;
    justify-content: center;
    min-width: 6px;
    height: var(--sp-2);
    border-radius: var(--radius-chip);
    background: var(--sig-neutral);
    color: var(--bg-raised);
  }

  /* The run segment takes its colour from the outcome (role-*), so the fill is currentColor. */
  .fill.run {
    background: currentColor;
  }

  .fill.tiny {
    min-width: var(--sp-4);
    height: var(--sp-4);
    overflow: visible;
    color: var(--fg-primary);
    border: 1px solid var(--fg-secondary);
    background: var(--bg-sunken);
  }

  /* Open-ended: the segment goes dashed, as the running bar does in the timeline. */
  .fill.open {
    background: repeating-linear-gradient(90deg, currentColor 0 var(--sp-2), transparent var(--sp-2) var(--sp-3));
  }

  .fill.wait.open {
    color: var(--sig-neutral);
  }

  .durations {
    display: flex;
    flex-wrap: wrap;
    gap: var(--sp-1) var(--sp-6);
  }

  .duration-row {
    display: inline-flex;
    align-items: baseline;
    gap: var(--sp-2);
  }

  .duration-row .value {
    font-size: var(--fs-emph);
  }

  /* One label style for every fact on this card. */
  .label {
    display: inline-flex;
    align-items: center;
    gap: var(--sp-1);
    color: var(--fg-secondary);
    font-size: var(--fs-micro);
    font-weight: var(--fw-label);
    letter-spacing: var(--tracking-caps);
    text-transform: uppercase;
    white-space: nowrap;
  }

  .stages {
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: var(--sp-3);
  }

  .stage {
    display: grid;
    align-content: start;
    gap: var(--sp-1);
    min-width: 0;
  }

  .stage.mid {
    justify-items: center;
    text-align: center;
  }

  .stage.end {
    justify-items: end;
    text-align: right;
  }

  /* A long "Running for 5m24s" shrinks and wraps inside its column rather than past the card edge. */
  .stage .value,
  .stage .label {
    max-width: 100%;
    overflow-wrap: anywhere;
    white-space: normal;
  }

  .value {
    color: var(--fg-primary);
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
    font-size: var(--fs-body);
  }

  .at {
    color: var(--fg-secondary);
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
    font-size: var(--fs-micro);
  }

  .muted {
    color: var(--fg-secondary);
  }

  /* The state word is not a link: neutral text, capitalised ("Running for 5m24s"). */
  .running-indicator {
    color: var(--fg-primary);
    text-transform: capitalize;
  }

  .role-ok { color: var(--sig-ok); }
  .role-info { color: var(--sig-info); }
  .role-danger { color: var(--sig-danger); }
  .role-warn { color: var(--sig-warn); }
  .role-neutral { color: var(--sig-neutral); }
  .role-purple { color: var(--sig-purple); }
  .role-paused { color: var(--sig-paused); }
</style>
