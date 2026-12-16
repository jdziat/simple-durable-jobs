// A whole row is a click target, but it must not break the things inside it:
// real links (new tab, middle-click), buttons, checkboxes, a text selection the
// reader is making, or a modified click that means "open elsewhere".

const INTERACTIVE = 'a, button, input, select, textarea, label, summary, [role="menu"], .error-peek'

export function shouldOpenRow(event: MouseEvent, selection: string = window.getSelection()?.toString() ?? ''): boolean {
  if (event.defaultPrevented || event.button !== 0) return false
  if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return false
  if (selection.trim().length > 0) return false
  // Duck-typed (not instanceof Element) so the decision runs without a DOM in unit tests.
  const target = event.target as { closest?: (selector: string) => unknown } | null
  return typeof target?.closest === 'function' && !target.closest(INTERACTIVE)
}
