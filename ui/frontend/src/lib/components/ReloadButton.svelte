<script lang="ts">
  import Button from './Button.svelte'

  // A reload that says it is working: disabled and "Reloading…" until the read settles, so a second
  // click cannot start a second read and a slow one is never mistaken for a button that did nothing.
  let {
    onReload,
    variant = 'primary',
  }: {
    /** Return the read's promise; the button stays busy until it settles (either way). */
    onReload: () => unknown
    variant?: 'primary' | 'secondary'
  } = $props()

  let busy = $state(false)

  async function run() {
    if (busy) return
    busy = true
    try {
      await onReload()
    } finally {
      busy = false
    }
  }
</script>

<Button {variant} size="sm" touch loading={busy} onclick={() => void run()}>{busy ? 'Reloading…' : 'Reload'}</Button>
