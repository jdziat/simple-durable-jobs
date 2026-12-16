import { describe, expect, test } from 'vitest'
import { createErrorNotifier } from './errorNotifier'
import { isNotFound } from '../rpcErrors'
import { Code, ConnectError } from '@connectrpc/connect'

describe('createErrorNotifier', () => {
  test('toasts once per distinct failure, not per poll, and re-arms after recovery', () => {
    const seen: string[] = []
    const notify = createErrorNotifier((m) => seen.push(m))
    notify(null)
    notify('boom')
    notify('boom')
    notify('boom')
    expect(seen).toEqual(['boom'])
    notify('other')
    expect(seen).toEqual(['boom', 'other'])
    notify(null)
    notify('other')
    expect(seen).toEqual(['boom', 'other', 'other'])
  })
})

describe('isNotFound', () => {
  test('only a Connect NotFound counts', () => {
    expect(isNotFound(new ConnectError('gone', Code.NotFound))).toBe(true)
    expect(isNotFound(new ConnectError('x', Code.Internal))).toBe(false)
    expect(isNotFound(new Error('not found'))).toBe(false)
  })
})
