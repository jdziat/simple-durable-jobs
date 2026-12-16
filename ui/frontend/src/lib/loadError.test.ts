import { describe, expect, test } from 'vitest'
import { DASHBOARD, failureLine, friendlyError, JOB, QUEUES, SCHEDULES, stripCode, WORKFLOW, WORKFLOWS } from './loadError'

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

describe('friendlyError names what was loading', () => {
  test('a job and a workflow say so; the list keeps its wording', () => {
    expect(friendlyError('[internal] x', JOB).summary).toBe('The server hit an error while loading this job.')
    expect(friendlyError('[permission_denied] x', JOB).summary).toBe('You are not allowed to see this job.')
    expect(friendlyError('[internal] x', WORKFLOW).summary).toBe('The server hit an error while loading this workflow.')
    expect(friendlyError('[unauthenticated] x', JOB).summary).toBe('You are not signed in.')
    expect(friendlyError('boom', JOB).summary).toBe('Something went wrong while loading this job.')
    expect(friendlyError('[invalid_argument] x', JOB).summary).toBe('The server did not accept this job id.')
    expect(friendlyError('[invalid_argument] x').summary).toBe('The server rejected this filter. Clear a filter and try again.')
    expect(friendlyError('[internal] x').summary).toBe('The server hit an error while loading jobs.')
  })
})

describe('stripCode and failureLine: no raw RPC codes, no sentence said twice', () => {
  test('the bracketed code goes, the message stays', () => {
    expect(stripCode('[unavailable] blip')).toBe('blip')
    expect(stripCode('[internal]  db is down')).toBe('db is down')
    expect(stripCode('plain')).toBe('plain')
    expect(stripCode(null)).toBe('')
    expect(stripCode('[Not_Found] x')).toBe('x')
  })

  test('failureLine drops the "while loading ..." tail the heading already carries', () => {
    expect(failureLine('[internal] x', JOB)).toBe('The server hit an error.')
    expect(failureLine('[internal] x', WORKFLOW)).toBe('The server hit an error.')
    expect(failureLine('boom', JOB)).toBe('Something went wrong.')
    expect(failureLine('[unavailable] x', JOB)).toBe('The server is unavailable right now.')
    expect(failureLine('[permission_denied] x', JOB)).toBe('You are not allowed to see this job.')
    expect(failureLine('TypeError: Failed to fetch', JOB)).toBe('Cannot reach the server. Check the connection.')
  })
})

describe('list pages name what failed to load', () => {
  test('each page gets its own noun in the same sentence', () => {
    expect(friendlyError('[internal] x', DASHBOARD).summary).toBe('The server hit an error while loading the dashboard.')
    expect(friendlyError('[internal] x', QUEUES).summary).toBe('The server hit an error while loading queues.')
    expect(friendlyError('[internal] x', SCHEDULES).summary).toBe('The server hit an error while loading schedules.')
    expect(friendlyError('[internal] x', WORKFLOWS).summary).toBe('The server hit an error while loading workflows.')
    expect(friendlyError('[permission_denied] x', QUEUES).summary).toBe('You are not allowed to see queues.')
  })

  test('the one-line form drops the tail the heading carries', () => {
    expect(failureLine('[internal] x', QUEUES)).toBe('The server hit an error.')
    expect(failureLine('boom', SCHEDULES)).toBe('Something went wrong.')
  })

  test('a rejected request reads as a filter only where there is one', () => {
    expect(friendlyError('[invalid_argument] x', WORKFLOWS).summary).toBe('The server did not accept this filter. Clear it and try again.')
    expect(friendlyError('[invalid_argument] x', DASHBOARD).summary).toBe('The server did not accept this request.')
  })
})
