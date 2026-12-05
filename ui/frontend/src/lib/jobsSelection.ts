// Selection helpers for the Jobs table. Pure and immutable: every function
// returns a new Set so a $state holding it is replaced, never mutated.

export function toggleId(selected: ReadonlySet<string>, id: string): Set<string> {
  const next = new Set(selected)
  if (next.has(id)) next.delete(id)
  else next.add(id)
  return next
}

/** Ids between `anchor` and `target` inclusive, in table order; just `target` if the anchor is not on the page. */
export function rangeIds(ordered: readonly string[], anchor: string | null, target: string): string[] {
  const to = ordered.indexOf(target)
  if (to < 0) return []
  const from = anchor ? ordered.indexOf(anchor) : -1
  if (from < 0) return [target]
  return ordered.slice(Math.min(from, to), Math.max(from, to) + 1)
}

/** Shift-click: set every id in the range to the same state the target is moving to. */
export function applyRange(selected: ReadonlySet<string>, ids: readonly string[], on: boolean): Set<string> {
  const next = new Set(selected)
  for (const id of ids) {
    if (on) next.add(id)
    else next.delete(id)
  }
  return next
}

/** Drops ids that are no longer on the page; returns the same Set when nothing vanished. */
export function pruneSelection(selected: ReadonlySet<string>, present: Iterable<string>): ReadonlySet<string> {
  const have = new Set(present)
  let vanished = false
  for (const id of selected) if (!have.has(id)) vanished = true
  if (!vanished) return selected
  const next = new Set<string>()
  for (const id of selected) if (have.has(id)) next.add(id)
  return next
}

export type PageSelection = 'none' | 'some' | 'all'

export function pageSelection(selected: ReadonlySet<string>, pageIds: readonly string[]): PageSelection {
  if (pageIds.length === 0) return 'none'
  let hit = 0
  for (const id of pageIds) if (selected.has(id)) hit++
  if (hit === 0) return 'none'
  return hit === pageIds.length ? 'all' : 'some'
}

/** -1 when nothing is focused yet: j lands on the first row, k on the last. */
export function stepIndex(current: number, count: number, dir: 1 | -1): number {
  if (count <= 0) return -1
  if (current < 0) return dir === 1 ? 0 : count - 1
  return Math.min(count - 1, Math.max(0, current + dir))
}
