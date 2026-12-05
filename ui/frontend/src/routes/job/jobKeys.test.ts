import { describe, expect, test } from 'vitest'
import { decideJobKey, type KeyLike } from './jobKeys'

const key = (k: string, over: Partial<KeyLike> = {}): KeyLike => ({ key: k, defaultPrevented: false, metaKey: false, ctrlKey: false, altKey: false, ...over })
const free = { typing: false, dialogOpen: false }

describe('decideJobKey', () => {
  test('Escape goes back and c copies the id', () => {
    expect(decideJobKey(key('Escape'), free)).toBe('back')
    expect(decideJobKey(key('c'), free)).toBe('copy-id')
  })

  test('nothing fires while typing, or while a dialog is open', () => {
    for (const k of ['Escape', 'c']) {
      expect(decideJobKey(key(k), { typing: true, dialogOpen: false })).toBeNull()
      expect(decideJobKey(key(k), { typing: false, dialogOpen: true })).toBeNull()
    }
  })

  test('an Escape another layer already handled (confirm, palette, waterfall panel) does not also leave the page', () => {
    expect(decideJobKey(key('Escape', { defaultPrevented: true }), free)).toBeNull()
  })

  test('modifier combinations belong to the browser or the palette', () => {
    expect(decideJobKey(key('c', { ctrlKey: true }), free)).toBeNull()
    expect(decideJobKey(key('c', { metaKey: true }), free)).toBeNull()
    expect(decideJobKey(key('c', { altKey: true }), free)).toBeNull()
  })

  test('a held key does not repeat the action', () => {
    expect(decideJobKey(key('c', { repeat: true }), free)).toBeNull()
  })

  test('other keys are ignored', () => {
    for (const k of ['j', 'k', 'x', '?', 'C', 'Enter']) expect(decideJobKey(key(k), free)).toBeNull()
  })
})
