import { describe, expect, test } from 'vitest'
import { BUILTIN_VIEWS, VIEWS_KEY, loadViews, removeView, saveView } from './savedViews'
import { parseJobsQuery } from './jobsQuery'

function memory(initial: Record<string, string> = {}) {
  const data = { ...initial }
  return {
    data,
    getItem: (k: string) => data[k] ?? null,
    setItem: (k: string, v: string) => { data[k] = v },
  }
}

const throwing = {
  getItem: () => { throw new Error('SecurityError') },
  setItem: () => { throw new Error('QuotaExceededError') },
}

describe('saved views', () => {
  test('the three built-in views parse to the filters they promise', () => {
    expect(BUILTIN_VIEWS.map((v) => v.name)).toEqual(['Needs attention', 'Stuck pending >10m', 'Running'])
    expect(parseJobsQuery(BUILTIN_VIEWS[0].query)).toMatchObject({ status: 'attention' })
    expect(parseJobsQuery(BUILTIN_VIEWS[1].query)).toMatchObject({ status: 'pending', until: '10m' })
    expect(parseJobsQuery(BUILTIN_VIEWS[2].query)).toMatchObject({ status: 'running' })
  })

  test('save then load round-trips; saving the same name replaces it', () => {
    const store = memory()
    const first = saveView([], 'My failures', 'status=failed', store)
    expect(first.stored).toBe(true)
    const second = saveView(first.views, 'my failures', 'status=failed&queue=emails', store)
    expect(second.views).toHaveLength(1)
    expect(loadViews(store)).toEqual([{ id: second.views[0].id, name: 'My failures', query: 'status=failed&queue=emails' }])
  })

  test('blank names are refused', () => {
    expect(saveView([], '   ', 'status=failed', memory()).stored).toBe(false)
  })

  test('remove deletes by id', () => {
    const store = memory()
    const { views } = saveView([], 'a', 'status=running', store)
    expect(removeView(views, views[0].id, store)).toEqual([])
    expect(loadViews(store)).toEqual([])
  })

  test('corrupt or hostile stored data loads as empty', () => {
    expect(loadViews(memory({ [VIEWS_KEY]: '{not json' }))).toEqual([])
    expect(loadViews(memory({ [VIEWS_KEY]: '{"a":1}' }))).toEqual([])
    expect(loadViews(memory({ [VIEWS_KEY]: '[1,null,{"id":"x"},{"id":"y","name":"ok","query":"q"}]' }))).toEqual([{ id: 'y', name: 'ok', query: 'q' }])
  })

  test('blocked storage never throws: loads empty, saves in memory only', () => {
    expect(loadViews(throwing)).toEqual([])
    const out = saveView([], 'x', 'status=running', throwing)
    expect(out.stored).toBe(false)
    expect(out.views).toHaveLength(1)
    expect(() => removeView(out.views, out.views[0].id, throwing)).not.toThrow()
    expect(loadViews(null)).toEqual([])
    expect(saveView([], 'x', 'q', null).stored).toBe(false)
  })
})
