// Keyboard model for the Jobs list: j/k move focus between rows, Enter opens
// (the focused control is the row's real link, so the browser does it), x
// selects, ? opens help, Esc clears the selection. Shortcuts stand down while
// the reader types, holds a modifier (Ctrl/Cmd+K is the command palette) or a
// dialog is open.

import { stepIndex } from '../../lib/jobsSelection'

export interface JobsKeyHandlers {
  onSelect: (id: string) => void
  onHelp: () => void
  onClear: () => void
  hasSelection: () => boolean
}

function typing(el: Element | null): boolean {
  if (!(el instanceof HTMLElement)) return false
  return ['INPUT', 'TEXTAREA', 'SELECT'].includes(el.tagName) && !(el instanceof HTMLInputElement && el.type === 'checkbox') || el.isContentEditable
}

function rows(): HTMLElement[] {
  return Array.from(document.querySelectorAll<HTMLElement>('[data-job-id]'))
}

function current(list: HTMLElement[]): number {
  const active = document.activeElement
  if (!active) return -1
  return list.findIndex((row) => row === active || row.contains(active))
}

export function attachJobsKeys(handlers: JobsKeyHandlers): () => void {
  function onKey(event: KeyboardEvent) {
    if (event.defaultPrevented || event.metaKey || event.ctrlKey || event.altKey) return
    if (typing(document.activeElement)) return
    if (document.querySelector('[role="dialog"][aria-modal="true"]')) return
    const list = rows()

    if (event.key === 'j' || event.key === 'k') {
      if (list.length === 0) return
      const next = stepIndex(current(list), list.length, event.key === 'j' ? 1 : -1)
      const link = list[next]?.querySelector<HTMLElement>('a.job-link')
      if (link) {
        event.preventDefault()
        link.focus()
        // The row, not the link: its scroll margins keep it clear of the sticky ticker and bulk bar.
        list[next].scrollIntoView({ block: 'nearest' })
      }
    } else if (event.key === 'x') {
      const row = list[current(list)]
      if (row?.dataset.jobId) {
        event.preventDefault()
        handlers.onSelect(row.dataset.jobId)
      }
    } else if (event.key === '?') {
      event.preventDefault()
      handlers.onHelp()
    } else if (event.key === 'Escape' && handlers.hasSelection()) {
      handlers.onClear()
    }
  }
  window.addEventListener('keydown', onKey)
  return () => window.removeEventListener('keydown', onKey)
}
