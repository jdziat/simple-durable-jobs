import { describe, expect, test } from 'vitest'
import { clampIndex, PAGE_STEP, treeAction } from './keys'

describe('treeAction', () => {
  test('arrows move one row and stop at the ends', () => {
    expect(treeAction('ArrowDown', 0, 4)).toEqual({ type: 'move', index: 1 })
    expect(treeAction('ArrowDown', 3, 4)).toEqual({ type: 'move', index: 3 })
    expect(treeAction('ArrowUp', 0, 4)).toEqual({ type: 'move', index: 0 })
    expect(treeAction('ArrowUp', 2, 4)).toEqual({ type: 'move', index: 1 })
  })

  test('Home, End and paging', () => {
    expect(treeAction('Home', 3, 10)).toEqual({ type: 'move', index: 0 })
    expect(treeAction('End', 3, 10)).toEqual({ type: 'move', index: 9 })
    expect(treeAction('PageDown', 1, 10)).toEqual({ type: 'move', index: 1 + PAGE_STEP })
    expect(treeAction('PageDown', 8, 10)).toEqual({ type: 'move', index: 9 })
    expect(treeAction('PageUp', 2, 10)).toEqual({ type: 'move', index: 0 })
  })

  test('Enter opens, Space toggles the panel, Escape closes it', () => {
    expect(treeAction('Enter', 0, 3)).toEqual({ type: 'open' })
    expect(treeAction(' ', 0, 3)).toEqual({ type: 'toggle' })
    expect(treeAction('Escape', 0, 3)).toEqual({ type: 'close' })
  })

  test('other keys, including the zoom keys the chart does not have, are ignored', () => {
    for (const key of ['+', '-', '=', 'a', 'Tab', 'ArrowLeft']) expect(treeAction(key, 0, 3)).toBeNull()
  })

  test('an empty tree answers nothing', () => {
    expect(treeAction('ArrowDown', 0, 0)).toBeNull()
  })

  test('an out-of-range index is pulled back before moving', () => {
    expect(treeAction('ArrowDown', 99, 4)).toEqual({ type: 'move', index: 3 })
    expect(clampIndex(99, 4)).toBe(3)
    expect(clampIndex(-3, 4)).toBe(0)
    expect(clampIndex(2, 0)).toBe(0)
  })
})
