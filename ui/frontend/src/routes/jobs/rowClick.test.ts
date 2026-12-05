import { describe, expect, test } from 'vitest'
import { shouldOpenRow } from './rowClick'

// shouldOpenRow only reads fields every MouseEvent has; a plain object stands in
// for the event so the decision is testable without a DOM.
function click(over: Record<string, unknown> = {}, target?: Element) {
  return { defaultPrevented: false, button: 0, metaKey: false, ctrlKey: false, shiftKey: false, altKey: false, target, ...over } as unknown as MouseEvent
}

describe('shouldOpenRow', () => {
  const cell = { closest: () => null } as unknown as Element
  const link = { closest: (sel: string) => (sel.includes('a,') ? {} : null) } as unknown as Element

  test('a plain click on a cell opens the row', () => {
    expect(shouldOpenRow(click({}, cell), '')).toBe(true)
  })

  test('modified, non-primary and prevented clicks never open it', () => {
    for (const over of [{ metaKey: true }, { ctrlKey: true }, { shiftKey: true }, { altKey: true }, { button: 1 }, { defaultPrevented: true }]) {
      expect(shouldOpenRow(click(over, cell), '')).toBe(false)
    }
  })

  test('a text selection in progress is not a click', () => {
    expect(shouldOpenRow(click({}, cell), 'SendEmail')).toBe(false)
    expect(shouldOpenRow(click({}, cell), '   ')).toBe(true)
  })

  test('clicks that land on a control inside the row are left to the control', () => {
    expect(shouldOpenRow(click({}, link), '')).toBe(false)
  })
})
