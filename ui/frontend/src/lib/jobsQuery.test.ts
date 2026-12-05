import { describe, expect, test } from 'vitest'
import {
  activeChips,
  emptyFilter,
  fromLocalInput,
  jobsHash,
  parseJobsQuery,
  parseMetaInput,
  parseMetaPair,
  resolveBound,
  serializeJobsQuery,
  serverStatus,
  toListQuery,
  toLocalInput,
  type JobsFilter,
} from './jobsQuery'

const NOW = Date.UTC(2026, 11, 4, 12, 0, 0)

const full: JobsFilter = {
  status: 'failed',
  queue: 'emails',
  type: 'SendEmail',
  q: 'invoice 42',
  tenant: 'acme',
  since: '24h',
  until: '10m',
  meta: ['region:us-east', 'team:payments'],
  sort: 'type',
  dir: 'asc',
  page: 3,
  all: false,
}

describe('parseJobsQuery', () => {
  test('the audit bug: a bare status deep link selects Failed', () => {
    expect(parseJobsQuery('#/jobs?status=failed')).toMatchObject({ status: 'failed', page: 1 })
  })

  test('round-trips every field', () => {
    const hash = jobsHash(full)
    expect(parseJobsQuery(hash)).toEqual(full)
    expect(jobsHash(parseJobsQuery(hash))).toBe(hash)
  })

  test('serialization is stable and omits defaults', () => {
    expect(jobsHash(emptyFilter())).toBe('#/jobs')
    expect(serializeJobsQuery({ ...emptyFilter(), status: 'failed', page: 1 })).toBe('status=failed')
    expect(serializeJobsQuery(full, { page: false })).not.toContain('page=')
  })

  test('accepts the legacy search param and prefers q', () => {
    expect(parseJobsQuery('#/jobs?search=old').q).toBe('old')
    expect(parseJobsQuery('#/jobs?search=old&q=new').q).toBe('new')
  })

  test('accepts a bare query string and a hash with no query', () => {
    expect(parseJobsQuery('status=running').status).toBe('running')
    expect(parseJobsQuery('#/jobs')).toEqual(emptyFilter())
    expect(parseJobsQuery('')).toEqual(emptyFilter())
  })

  test.each([
    ['unknown status', '#/jobs?status=exploded', { status: '' }],
    ['status case is exact', '#/jobs?status=FAILED', { status: '' }],
    ['non-numeric page', '#/jobs?page=abc', { page: 1 }],
    ['zero page', '#/jobs?page=0', { page: 1 }],
    ['negative page', '#/jobs?page=-4', { page: 1 }],
    ['fractional page keeps the integer part', '#/jobs?page=2.9', { page: 2 }],
    ['unknown sort key', '#/jobs?sort=password:asc', { sort: '' }],
    ['sort dir defaults to desc', '#/jobs?sort=queue:sideways', { sort: 'queue', dir: 'desc' }],
    ['garbage since', '#/jobs?since=yesterdayish', { since: '' }],
    ['zero relative since', '#/jobs?since=0m', { since: '' }],
    ['meta without a value', '#/jobs?meta=region:', { meta: [] }],
    ['meta without a colon', '#/jobs?meta=region', { meta: [] }],
    ['meta with an empty key', '#/jobs?meta=:x', { meta: [] }],
  ])('malformed input degrades quietly: %s', (_name, hash, expected) => {
    expect(parseJobsQuery(hash)).toMatchObject(expected)
  })

  test('never throws on hostile input', () => {
    const hostile = [
      '#/jobs?status=%E0%A4%A',
      '#/jobs?q=%',
      '#/jobs?&&&===&',
      '#/jobs?meta=' + 'k'.repeat(10_000) + ':v',
      '#/jobs?q=' + 'x'.repeat(100_000),
      '\u0000\u0001',
      '#/jobs?since=' + '9'.repeat(500),
      undefined as unknown as string,
      null as unknown as string,
      42 as unknown as string,
    ]
    for (const input of hostile) {
      expect(() => parseJobsQuery(input)).not.toThrow()
      // And what it returns always re-serializes without throwing.
      expect(() => jobsHash(parseJobsQuery(input))).not.toThrow()
    }
    expect(parseJobsQuery('#/jobs?q=' + 'x'.repeat(100_000)).q.length).toBeLessThanOrEqual(256)
  })

  test('caps metadata pairs and drops duplicates', () => {
    const many = Array.from({ length: 12 }, (_, i) => `meta=k${i}:v`).join('&')
    expect(parseJobsQuery(`#/jobs?${many}`).meta).toHaveLength(5)
    expect(parseJobsQuery('#/jobs?meta=a:1&meta=a:1').meta).toEqual(['a:1'])
  })

  test('a colon inside a metadata value survives', () => {
    expect(parseJobsQuery('#/jobs?meta=url:http%3A%2F%2Fx').meta).toEqual(['url:http://x'])
  })

  test('special characters round-trip', () => {
    const f = { ...emptyFilter(), q: 'a&b=c #d?e', type: 'ünï/cødé' }
    expect(parseJobsQuery(jobsHash(f))).toMatchObject({ q: 'a&b=c #d?e', type: 'ünï/cødé' })
  })
})

describe('all=1 (a deliberate unfiltered view)', () => {
  test('round-trips, and is dropped when a status is set', () => {
    expect(parseJobsQuery('#/jobs?all=1').all).toBe(true)
    expect(jobsHash({ ...emptyFilter(), all: true })).toBe('#/jobs?all=1')
    expect(parseJobsQuery('#/jobs?all=1&status=failed').all).toBe(false)
    expect(jobsHash({ ...emptyFilter(), all: true, status: 'failed' })).toBe('#/jobs?status=failed')
    expect(parseJobsQuery('#/jobs?all=yes').all).toBe(false)
  })
})

describe('metadata input', () => {
  test('parses pairs separated by spaces or commas and reports the rest', () => {
    expect(parseMetaInput('region:us-east, team:payments  nope')).toEqual({
      pairs: ['region:us-east', 'team:payments'],
      invalid: ['nope'],
    })
    expect(parseMetaInput('')).toEqual({ pairs: [], invalid: [] })
    expect(parseMetaPair(' a : b ')).toBe('a:b')
  })
})

describe('time bounds', () => {
  test('relative bounds count back from now', () => {
    expect(resolveBound('15m', NOW)?.getTime()).toBe(NOW - 15 * 60_000)
    expect(resolveBound('7d', NOW)?.getTime()).toBe(NOW - 7 * 86_400_000)
    expect(resolveBound('', NOW)).toBeNull()
    expect(resolveBound('nonsense', NOW)).toBeNull()
  })

  test('an absolute bound is that instant', () => {
    expect(resolveBound('2026-12-04T10:00:00.000Z', NOW)?.toISOString()).toBe('2026-12-04T10:00:00.000Z')
  })

  test('datetime-local conversion round-trips and rejects relative tokens', () => {
    const iso = fromLocalInput('2026-12-04T10:30')
    expect(iso).not.toBe('')
    expect(toLocalInput(iso)).toBe('2026-12-04T10:30')
    expect(toLocalInput('1h')).toBe('')
    expect(fromLocalInput('not a date')).toBe('')
  })
})

describe('toListQuery', () => {
  test('maps "Needs attention" to the server failed status and leaves the rest alone', () => {
    expect(serverStatus('attention')).toBe('failed')
    expect(serverStatus('dead-lettered')).toBe('dead-lettered')
    expect(serverStatus('')).toBe('')
  })

  test('builds the request, resolving relative bounds at call time', () => {
    const q = toListQuery(full, NOW)
    expect(q).toMatchObject({
      status: 'failed',
      queue: 'emails',
      type: 'SendEmail',
      search: 'invoice 42',
      tenant: 'acme',
      page: 3,
      limit: 20,
      sortKey: 'type',
      sortDir: 'asc',
      metaContains: { region: 'us-east', team: 'payments' },
    })
    expect(q.since?.getTime()).toBe(NOW - 86_400_000)
    expect(q.until?.getTime()).toBe(NOW - 10 * 60_000)
  })

  test('no explicit sort sends no sort_key so the server keeps its per-view default', () => {
    expect(toListQuery(emptyFilter(), NOW).sortKey).toBe('')
    expect(toListQuery({ ...emptyFilter(), sort: 'createdAt' }, NOW).sortKey).toBe('created_at')
  })
})

describe('activeChips', () => {
  test('one chip per active filter; removing it clears only that field', () => {
    const chips = activeChips(full)
    expect(chips.map((c) => c.id)).toEqual(['status', 'queue', 'type', 'q', 'tenant', 'since', 'until', 'meta:region:us-east', 'meta:team:payments'])
    expect(chips.find((c) => c.id === 'since')?.label).toBe('last 24h')
    expect(chips.find((c) => c.id === 'until')?.label).toBe('older than 10m')
    expect(chips.find((c) => c.id === 'meta:team:payments')?.clear).toEqual({ meta: ['region:us-east'] })
  })

  test('sort and page are not filters', () => {
    expect(activeChips({ ...emptyFilter(), sort: 'type', page: 4 })).toEqual([])
  })
})
