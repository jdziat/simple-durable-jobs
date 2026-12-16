<script lang="ts">
  import type { Snippet } from 'svelte'
  import FrozenNotice from './FrozenNotice.svelte'

  export interface Crumb {
    label: string
    /** Omit on the current page. The last crumb always carries aria-current. */
    href?: string
    mono?: boolean
    /** Runs on a click; call preventDefault to take over from the link (e.g. go back through history). */
    onclick?: (event: MouseEvent) => void
  }

  let {
    title,
    breadcrumbs = [],
    subtitle,
    after,
    meta,
    actions,
    level = 1,
    frozenScope = 'Lists',
    status,
  }: {
    title: string
    breadcrumbs?: Crumb[]
    subtitle?: string
    /** Inline with the title, e.g. a status badge. */
    after?: Snippet
    /** Below the title, e.g. an id with a copy button. */
    meta?: Snippet
    actions?: Snippet
    /** Always 1 in the app. The component gallery renders sample headers as h3 so the page keeps a single h1. */
    level?: 1 | 3
    /** What stops refreshing while live updates are frozen ("This job" on a detail page). */
    frozenScope?: string
    /** A state of the page (stale data) shown in the header's reserved slot, beside the frozen notice. */
    status?: Snippet
  } = $props()
</script>

<!-- "header" is a class hook kept for the e2e selectors that scope to .header. -->
<header class="page-header header" class:flat={breadcrumbs.length === 0 && level === 1}>
  <!-- A page with a trail has a fixed-height slot above the title (trail left, notices right), so the h1 sits
       at the same y whether or not a notice shows. A page WITHOUT a trail has no slot at all: the title row
       starts right under the app bar, and its notices sit in that row, beside the title. -->
  {#if breadcrumbs.length > 0}
  <div class="crumb-slot">
    {#if true}
      <nav class="crumbs" aria-label="Breadcrumb">
        <ol>
          {#each breadcrumbs as crumb, i (i)}
            {@const last = i === breadcrumbs.length - 1}
            <li>
              {#if crumb.href && !last}
                <a href={crumb.href} class:mono={crumb.mono} onclick={crumb.onclick}>{crumb.label}</a>
              {:else}
                <span class:mono={crumb.mono} aria-current={last ? 'page' : undefined}>{crumb.label}</span>
              {/if}
            </li>
          {/each}
        </ol>
      </nav>
    {/if}
    <!-- The frozen notice lives in this slot, which is always as tall as it: freezing moves nothing. -->
    {#if level === 1}
      <div class="slot-status">
        {#if status}{@render status()}{/if}
        <FrozenNotice scope={frozenScope} />
      </div>
    {/if}
  </div>
  {/if}
  <div class="title-row">
    <div class="title-block">
      <div class="title-line">
        <!-- tabindex -1: route changes move focus here so assistive tech announces the new page. -->
        {#if level === 1}
          <h1 tabindex="-1" data-page-title>{title}</h1>
        {:else}
          <h3 class="demo-title">{title}</h3>
        {/if}
        {#if after}{@render after()}{/if}
      </div>
      {#if subtitle}<p class="subtitle">{subtitle}</p>{/if}
      {#if meta}<div class="meta-slot">{@render meta()}</div>{/if}
    </div>
    {#if breadcrumbs.length === 0 && level === 1}
      <div class="slot-status inline">
        {#if status}{@render status()}{/if}
        <FrozenNotice scope={frozenScope} />
      </div>
    {/if}
    {#if actions}
      <div class="actions">{@render actions()}</div>
    {/if}
  </div>
</header>

<style>
  .page-header {
    display: grid;
    gap: var(--sp-1);
    min-width: 0;
    /* Pull the content up so the title anchors the group below it rather than
       floating midway between the chrome and the content. */
    margin-bottom: calc(var(--sp-2) * -1);
  }

  .crumb-slot {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: var(--sp-3);
    /* Tall enough for a 44px notice with room around it: the slot is always this high, so a
       frozen or stale notice moves nothing. */
    height: var(--sp-12);
    min-width: 0;
  }

  .slot-status {
    display: flex;
    flex: 0 1 auto;
    align-items: center;
    justify-content: flex-end;
    gap: var(--sp-2);
    min-width: 0;
  }

  /* No trail: the row is as tall as a notice from 768px up, so a notice appearing moves nothing; below that
     the notice takes its own line when it exists. */
  @media (min-width: 768px) {
    .flat .title-row {
      align-items: center;
      min-height: var(--sp-12);
    }
  }

  .slot-status.inline {
    margin-left: auto;
  }

  @media (max-width: 767px) {
    .slot-status.inline:not(:has(*)) {
      display: none;
    }

    .slot-status.inline {
      order: 5;
      justify-content: flex-start;
      margin-left: 0;
    }
  }

  .crumbs {
    flex: 1 1 0;
    min-width: 0;
    overflow: hidden;
  }

  .crumbs ol {
    display: flex;
    flex-wrap: nowrap;
    align-items: center;
    list-style: none;
    white-space: nowrap;
    font-size: var(--fs-label);
    line-height: var(--lh-dense);
  }

  .crumbs li {
    display: inline-flex;
    align-items: center;
    min-height: 24px;
    min-width: 0;
  }

  .crumbs li + li::before {
    content: '/';
    margin: 0 var(--sp-2);
    color: var(--fg-muted);
  }

  .crumbs a {
    display: inline-flex;
    align-items: center;
    min-height: 24px;
    color: var(--accent);
    text-decoration: none;
  }

  .crumbs a:hover {
    color: var(--fg-primary);
    text-decoration: underline;
  }

  .crumbs span {
    color: var(--fg-secondary);
  }

  .crumbs .mono {
    font-family: var(--font-mono);
    font-feature-settings: var(--num);
  }

  /* One fixed row height so the title sits on the same baseline on every route,
     whatever the actions on the right are. */
  .title-row {
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: var(--sp-4);
    min-height: var(--ctl-md);
    min-width: 0;
  }

  .title-block {
    display: grid;
    gap: var(--sp-1);
    min-width: 0;
  }

  .title-line {
    display: flex;
    align-items: center;
    /* The h1 is centred in this fixed line, so extra rows below it (id, subtitle) never move it. */
    min-height: var(--ctl-md);
    flex-wrap: wrap;
    gap: var(--sp-3);
    min-width: 0;
  }

  h1,
  .demo-title {
    margin: 0;
    min-width: 0;
    color: var(--fg-primary);
    font-size: var(--fs-title);
    font-weight: var(--fw-head);
    line-height: var(--lh-dense);
    overflow-wrap: anywhere;
  }

  /* Focus is moved here by script, not by the user tabbing, so no ring. */
  h1:focus {
    outline: none;
  }

  .subtitle {
    color: var(--fg-secondary);
    font-size: var(--fs-body);
  }

  .actions {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: flex-end;
    gap: var(--sp-2);
  }

  @media (max-width: 767px) {
    .crumbs li,
    .crumbs a {
      min-height: var(--ctl-touch);
    }

    .crumbs a {
      display: inline-flex;
      align-items: center;
    }

    /* Title, then its actions, then the facts under it: the controls are not pushed down the screen by an id line. */
    .title-row {
      display: grid;
      grid-template-columns: minmax(0, 1fr);
      gap: var(--sp-2);
    }

    .title-block {
      display: contents;
    }

    .title-line {
      order: 1;
    }

    .subtitle {
      order: 2;
    }

    .actions {
      order: 3;
      justify-content: flex-start;
    }

    .meta-slot {
      order: 4;
    }
  }
</style>
