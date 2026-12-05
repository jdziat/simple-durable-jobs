<script lang="ts">
  import { statusToken } from '../status'

  let { status, size = 12 }: { status: string; size?: number } = $props()

  let role = $derived(statusToken(status).role)
</script>

<!-- The shape repeats what the colour says, so a status is never colour alone:
     completed = tick in a circle, running = play, pending/retrying = hollow diamond,
     failed = triangle, cancelled = square with a bar, paused = two bars, waiting = dotted ring. -->
<svg
  class={`glyph role-${role}`}
  width={size}
  height={size}
  viewBox="0 0 12 12"
  aria-hidden="true"
  focusable="false"
>
  {#if role === 'ok'}
    <circle cx="6" cy="6" r="5.25" fill="currentColor" />
    <path d="M3.4 6.2 5.2 8l3.4-3.8" fill="none" stroke="var(--bg-raised)" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" />
  {:else if role === 'info'}
    <circle cx="6" cy="6" r="5.25" fill="none" stroke="currentColor" stroke-width="1.5" />
    <path d="M4.8 3.6 8.4 6 4.8 8.4Z" fill="currentColor" />
  {:else if role === 'warn'}
    <path d="M6 1 11 6 6 11 1 6Z" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linejoin="round" />
  {:else if role === 'danger'}
    <path d="M6 1.2 11.3 10.6H.7Z" fill="currentColor" stroke="currentColor" stroke-width="1" stroke-linejoin="round" />
    <path d="M6 4.6v2.6" stroke="var(--bg-raised)" stroke-width="1.4" stroke-linecap="round" />
  {:else if role === 'paused'}
    <rect x="2.4" y="2" width="2.6" height="8" rx=".6" fill="currentColor" />
    <rect x="7" y="2" width="2.6" height="8" rx=".6" fill="currentColor" />
  {:else if role === 'purple'}
    <circle cx="6" cy="6" r="4.6" fill="none" stroke="currentColor" stroke-width="1.5" stroke-dasharray="2 2" />
  {:else}
    <rect x="1.4" y="1.4" width="9.2" height="9.2" rx="1.2" fill="none" stroke="currentColor" stroke-width="1.5" />
    <path d="M3.6 6h4.8" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" />
  {/if}
</svg>

<style>
  .glyph {
    display: inline-block;
    flex: 0 0 auto;
    color: var(--sig-neutral);
  }

  .role-ok { color: var(--sig-ok); }
  .role-info { color: var(--sig-info); }
  .role-danger { color: var(--sig-danger); }
  .role-warn { color: var(--sig-warn); }
  .role-neutral { color: var(--sig-neutral); }
  .role-purple { color: var(--sig-purple); }
  .role-paused { color: var(--sig-paused); }
</style>
