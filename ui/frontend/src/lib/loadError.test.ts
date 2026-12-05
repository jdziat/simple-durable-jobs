import { describe, expect, test } from 'vitest'
import { friendlyError } from './loadError'

describe('friendlyError (D14)', () => {
  test.each([
    ['[internal] boom', 'The server hit an error while loading jobs.'],
    ['[unavailable] upstream', 'The server is unavailable right now.'],
    ['[deadline_exceeded] slow', 'The server took too long to answer.'],
    ['[unauthenticated] no token', 'You are not signed in.'],
    ['[permission_denied] nope', 'You are not allowed to see these jobs.'],
    ['TypeError: Failed to fetch', 'Cannot reach the server. Check the connection.'],
  ])('%s', (raw, summary) => {
    expect(friendlyError(raw)).toEqual({ summary, detail: raw })
  })

  test('an unknown shape still gets a plain summary and keeps the raw text', () => {
    expect(friendlyError('[brand_new] x').summary).toBe('Something went wrong while loading jobs.')
    expect(friendlyError(null)).toEqual({ summary: 'Something went wrong while loading jobs.', detail: '' })
  })
})
