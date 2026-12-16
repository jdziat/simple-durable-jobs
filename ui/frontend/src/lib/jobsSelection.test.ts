import { describe, expect, test } from 'vitest'
import { applyRange, pageSelection, pruneSelection, rangeIds, stepIndex, toggleId } from './jobsSelection'

const page = ['a', 'b', 'c', 'd', 'e']

describe('selection', () => {
  test('toggle returns a new set and never mutates the old one', () => {
    const before = new Set(['a'])
    const after = toggleId(before, 'b')
    expect([...before]).toEqual(['a'])
    expect([...after].sort()).toEqual(['a', 'b'])
    expect([...toggleId(after, 'a')]).toEqual(['b'])
  })

  test('range covers both directions and falls back to the target alone', () => {
    expect(rangeIds(page, 'b', 'd')).toEqual(['b', 'c', 'd'])
    expect(rangeIds(page, 'd', 'b')).toEqual(['b', 'c', 'd'])
    expect(rangeIds(page, null, 'c')).toEqual(['c'])
    expect(rangeIds(page, 'zzz', 'c')).toEqual(['c'])
    expect(rangeIds(page, 'a', 'zzz')).toEqual([])
  })

  test('applyRange adds or removes the whole range', () => {
    expect([...applyRange(new Set(['a']), ['b', 'c'], true)].sort()).toEqual(['a', 'b', 'c'])
    expect([...applyRange(new Set(['a', 'b', 'c']), ['b', 'c'], false)]).toEqual(['a'])
  })

  test('prune drops vanished ids and keeps identity when nothing vanished', () => {
    const sel = new Set(['a', 'x'])
    expect([...pruneSelection(sel, page)]).toEqual(['a'])
    const stable = new Set(['a', 'b'])
    expect(pruneSelection(stable, page)).toBe(stable)
  })

  test('page selection state', () => {
    expect(pageSelection(new Set(), page)).toBe('none')
    expect(pageSelection(new Set(['a']), page)).toBe('some')
    expect(pageSelection(new Set(page), page)).toBe('all')
    expect(pageSelection(new Set(['a']), [])).toBe('none')
    // Ids off the page do not make a partly-selected page look fully selected.
    expect(pageSelection(new Set(['a', 'x', 'y', 'z', 'w']), page)).toBe('some')
  })

  test('keyboard stepping clamps at the ends and starts sensibly', () => {
    expect(stepIndex(-1, 5, 1)).toBe(0)
    expect(stepIndex(-1, 5, -1)).toBe(4)
    expect(stepIndex(2, 5, 1)).toBe(3)
    expect(stepIndex(4, 5, 1)).toBe(4)
    expect(stepIndex(0, 5, -1)).toBe(0)
    expect(stepIndex(0, 0, 1)).toBe(-1)
  })
})
