// Keyboard shortcuts on the job page: Escape goes back to the list, `c` copies the
// job id. Both stand down for anything that already owns the key: a typed field, a
// modifier (Ctrl/Cmd+K is the command palette), an open dialog, or an Escape another
// layer already handled (it called preventDefault: the confirm, the palette, the
// waterfall's own panel).

export type JobKeyAction = 'back' | 'copy-id' | null

export interface KeyContext {
  /** The focused element is an input, textarea, select or contenteditable. */
  typing: boolean
  /** A modal dialog is open. */
  dialogOpen: boolean
}

export interface KeyLike {
  key: string
  defaultPrevented: boolean
  metaKey: boolean
  ctrlKey: boolean
  altKey: boolean
  repeat?: boolean
}

export function decideJobKey(event: KeyLike, ctx: KeyContext): JobKeyAction {
  if (event.defaultPrevented || event.metaKey || event.ctrlKey || event.altKey || event.repeat) return null
  if (ctx.typing || ctx.dialogOpen) return null
  if (event.key === 'Escape') return 'back'
  if (event.key === 'c') return 'copy-id'
  return null
}

export function isTyping(el: Element | null): boolean {
  if (!(el instanceof HTMLElement)) return false
  if (el.isContentEditable) return true
  if (el.tagName === 'TEXTAREA' || el.tagName === 'SELECT') return true
  return el instanceof HTMLInputElement && el.type !== 'checkbox' && el.type !== 'radio' && el.type !== 'button'
}

export function attachJobKeys(handlers: { back: () => void; copyId: () => void }): () => void {
  function onKey(event: KeyboardEvent) {
    const action = decideJobKey(event, {
      typing: isTyping(document.activeElement),
      dialogOpen: document.querySelector('[role="dialog"][aria-modal="true"]') !== null,
    })
    if (action === 'back') {
      event.preventDefault()
      handlers.back()
    } else if (action === 'copy-id') {
      event.preventDefault()
      handlers.copyId()
    }
  }
  window.addEventListener('keydown', onKey)
  return () => window.removeEventListener('keydown', onKey)
}
