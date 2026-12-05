// Keyboard model for the waterfall tree. Pure: the component feeds it a key and
// the current position and acts on the answer.
//
//   ArrowDown / ArrowUp   next / previous row (stops at the ends, no wrap)
//   Home / End            first / last row
//   PageDown / PageUp     five rows
//   Enter                 open the focused job (a fan-out header opens its panel)
//   Space                 show / hide the side panel for the focused row
//   Escape                close the side panel
//
// There is no zoom in this chart, so '+' and '-' are not bound.

export type TreeAction =
  | { type: 'move'; index: number }
  | { type: 'open' }
  | { type: 'toggle' }
  | { type: 'close' }

export const PAGE_STEP = 5

export function treeAction(key: string, index: number, count: number): TreeAction | null {
  if (count <= 0) return null
  const last = count - 1
  const at = Math.min(Math.max(index, 0), last)
  switch (key) {
    case 'ArrowDown': return { type: 'move', index: Math.min(at + 1, last) }
    case 'ArrowUp': return { type: 'move', index: Math.max(at - 1, 0) }
    case 'PageDown': return { type: 'move', index: Math.min(at + PAGE_STEP, last) }
    case 'PageUp': return { type: 'move', index: Math.max(at - PAGE_STEP, 0) }
    case 'Home': return { type: 'move', index: 0 }
    case 'End': return { type: 'move', index: last }
    case 'Enter': return { type: 'open' }
    case ' ': return { type: 'toggle' }
    case 'Escape': return { type: 'close' }
    default: return null
  }
}

/** The roving-tabindex position after the row list changed (a filter, a refresh). */
export function clampIndex(index: number, count: number): number {
  if (count <= 0) return 0
  return Math.min(Math.max(index, 0), count - 1)
}
