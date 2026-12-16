import { describe, expect, test } from 'vitest'
import { createBackNav, hashOf, isListHash, isPlainClick, LAST_LIST_KEY } from './backNav'

function store(initial: Record<string, string> = {}) {
  const data = { ...initial }
  return { data, getItem: (k: string) => data[k] ?? null, setItem: (k: string, v: string) => { data[k] = v } }
}

describe('hash helpers', () => {
  test('the list is #/jobs and #/jobs?..., a detail page is not', () => {
    expect(isListHash('#/jobs')).toBe(true)
    expect(isListHash('#/jobs?status=failed')).toBe(true)
    expect(isListHash('#/jobs/abc')).toBe(false)
    expect(isListHash('#/jobsx')).toBe(false)
    expect(isListHash('')).toBe(false)
  })

  test('hashOf takes the fragment of a full URL', () => {
    expect(hashOf('http://x/ui/#/jobs?status=failed')).toBe('#/jobs?status=failed')
    expect(hashOf('http://x/ui/')).toBe('')
    expect(hashOf(undefined)).toBe('')
  })
})

describe('createBackNav', () => {
  test('leaving the list for a job remembers the list query and says history can go back', () => {
    const s = store()
    const nav = createBackNav(s)
    nav.note('http://x/#/jobs?status=failed&queue=emails')
    expect(nav.cameFromList()).toBe(true)
    expect(nav.listHash()).toBe('#/jobs?status=failed&queue=emails')
  })

  test('arriving from anywhere else (a pasted link, another job, a workflow) cannot go back, but keeps the last list', () => {
    const s = store()
    const nav = createBackNav(s)
    nav.note('http://x/#/jobs?status=paused')
    nav.note('http://x/#/jobs/abc')
    expect(nav.cameFromList()).toBe(false)
    expect(nav.listHash()).toBe('#/jobs?status=paused')
    nav.note(undefined)
    expect(nav.cameFromList()).toBe(false)
  })

  test('the last list survives a reload (a new instance over the same storage)', () => {
    const s = store()
    createBackNav(s).note('http://x/#/jobs?status=failed')
    const afterReload = createBackNav(s)
    expect(afterReload.cameFromList()).toBe(false)
    expect(afterReload.listHash()).toBe('#/jobs?status=failed')
  })

  test('nothing remembered means a bare #/jobs', () => {
    expect(createBackNav(store()).listHash()).toBe('#/jobs')
  })

  test('a stored value that is not a list hash is ignored', () => {
    expect(createBackNav(store({ [LAST_LIST_KEY]: '#/queues' })).listHash()).toBe('#/jobs')
    expect(createBackNav(store({ [LAST_LIST_KEY]: 'javascript:alert(1)' })).listHash()).toBe('#/jobs')
  })

  test('blocked storage never throws and falls back to a bare list', () => {
    const blocked = { getItem: () => { throw new Error('denied') }, setItem: () => { throw new Error('denied') } }
    const nav = createBackNav(blocked)
    expect(() => nav.note('http://x/#/jobs?status=failed')).not.toThrow()
    expect(nav.cameFromList()).toBe(true)
    expect(nav.listHash()).toBe('#/jobs')
    expect(createBackNav(null).listHash()).toBe('#/jobs')
  })
})

describe('isPlainClick', () => {
  const base = { button: 0, metaKey: false, ctrlKey: false, shiftKey: false, altKey: false, defaultPrevented: false }
  test('only an unmodified primary click is followed in place', () => {
    expect(isPlainClick(base)).toBe(true)
    expect(isPlainClick({ ...base, ctrlKey: true })).toBe(false)
    expect(isPlainClick({ ...base, metaKey: true })).toBe(false)
    expect(isPlainClick({ ...base, button: 1 })).toBe(false)
    expect(isPlainClick({ ...base, defaultPrevented: true })).toBe(false)
  })
})
