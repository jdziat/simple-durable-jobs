import { Code, ConnectError } from '@connectrpc/connect'
import { describe, expect, test } from 'vitest'
import { isInvalidArgument, isMissing, isNotFound } from './rpcErrors'

describe('rpcErrors', () => {
  test('not found and a refused id both mean "nothing at this id"', () => {
    expect(isMissing(new ConnectError('x', Code.NotFound))).toBe(true)
    expect(isMissing(new ConnectError('x', Code.InvalidArgument))).toBe(true)
    expect(isNotFound(new ConnectError('x', Code.InvalidArgument))).toBe(false)
    expect(isInvalidArgument(new ConnectError('x', Code.InvalidArgument))).toBe(true)
  })

  test('a server failure, an auth failure and a plain Error are not "missing"', () => {
    for (const e of [new ConnectError('x', Code.Internal), new ConnectError('x', Code.PermissionDenied), new ConnectError('x', Code.Unauthenticated), new Error('x'), null]) {
      expect(isMissing(e)).toBe(false)
    }
  })
})
