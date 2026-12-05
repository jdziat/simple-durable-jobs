import { describe, expect, test } from 'vitest'
import { lifecycleOf, MIN_SHARE, type LifecycleInput } from './lifecycle'

const NOW = Date.parse('2026-12-04T12:00:00Z')
const at = (s: number) => new Date(NOW + s * 1000)
const job = (over: Partial<LifecycleInput>): LifecycleInput => ({ status: 'completed', createdAt: at(-100), startedAt: at(-95), completedAt: at(-65), deadLetteredAt: null, ...over })

describe('lifecycleOf: readings', () => {
  test('a completed job: created, waited 5s, ran 30s, completed', () => {
    const l = lifecycleOf(job({}), NOW)
    expect(l).toMatchObject({ waitMs: 5000, runMs: 30_000, waitOpen: false, runOpen: false, waitText: '5s', runText: '30s' })
    expect(l.end).toMatchObject({ label: 'Completed', status: 'completed', open: false, caption: '' })
    expect(l.end.at?.ago).toBe('1m5s ago')
    expect(l.text).toBe('Waited 5s, ran 30s, then completed.')
  })

  test('a failed job ends in Failed, a dead-lettered one too (its status string is still failed)', () => {
    expect(lifecycleOf(job({ status: 'failed' }), NOW).end).toMatchObject({ label: 'Failed', status: 'failed' })
    const dl = lifecycleOf(job({ status: 'failed', deadLetteredAt: at(-60) }), NOW)
    expect(dl.end).toMatchObject({ label: 'Failed', status: 'failed', open: false })
    expect(dl.text).toBe('Waited 5s, ran 30s, then failed.')
  })

  test('a running job has an open run segment that ends now, and no end time', () => {
    const l = lifecycleOf(job({ status: 'running', completedAt: null }), NOW)
    expect(l).toMatchObject({ runOpen: true, runMs: 95_000, waitMs: 5000 })
    expect(l.end).toMatchObject({ label: 'Running', open: true, at: null })
    expect(l.text).toBe('Waited 5s, running 1m35s so far.')
  })

  test('B3: the running cell reads "Running for 5m38s": a space, never "Runningfor"', () => {
    const l = lifecycleOf(job({ status: 'running', completedAt: null, startedAt: at(-338) }), NOW)
    expect(l.end.caption).toBe('Running for 5m38s')
    expect(l.end.caption).toMatch(/^Running for \d/)
    expect(l.end.caption).not.toMatch(/Runningfor/)
  })

  test('other open states are captioned with their word', () => {
    expect(lifecycleOf(job({ status: 'pending', startedAt: null, completedAt: null }), NOW).end.caption).toBe('Pending')
    expect(lifecycleOf(job({ status: 'paused', completedAt: null }), NOW).end.caption).toBe('Paused')
  })

  test('a pending job is still waiting: open wait, no run', () => {
    const l = lifecycleOf(job({ status: 'pending', startedAt: null, completedAt: null }), NOW)
    expect(l).toMatchObject({ waitOpen: true, waitMs: 100_000, runMs: null, runShare: 0, waitShare: 1 })
    expect(l.text).toBe('Waiting 1m40s so far.')
  })

  test('a job cancelled before it started waited until it was cancelled and never ran', () => {
    const l = lifecycleOf(job({ status: 'cancelled', startedAt: null, completedAt: at(-40) }), NOW)
    expect(l).toMatchObject({ waitMs: 60_000, runMs: null, waitOpen: false })
    expect(l.text).toBe('Waited 1m0s, then cancelled.')
  })

  test('no timestamps at all reads as the status, never NaN', () => {
    const l = lifecycleOf(job({ createdAt: null, startedAt: null, completedAt: null, status: 'pending' }), NOW)
    expect(l).toMatchObject({ waitMs: null, runMs: null, created: null, waitText: '—', runText: '—' })
    expect(l.text).toBe('Pending.')
    const none = lifecycleOf({ status: '', createdAt: null, startedAt: null, completedAt: null, deadLetteredAt: null }, NOW)
    expect(none.end.label).toBe('Unknown')
    expect(none.text).not.toMatch(/NaN|undefined/)
  })

  test('a clock that is behind the server never gives a negative duration', () => {
    const l = lifecycleOf(job({ status: 'running', completedAt: null, createdAt: at(10), startedAt: at(20) }), NOW)
    expect(l.waitMs).toBe(10_000)
    expect(l.runMs).toBe(0)
  })
})

describe('B2: the bar is proportional and says when it is not', () => {
  const l = (waitS: number, runS: number) => lifecycleOf(job({ createdAt: at(-(waitS + runS)), startedAt: at(-runS), completedAt: at(0) }), NOW)

  test('5s : 30s and 2s : 1h59m do not look alike', () => {
    const a = l(5, 30)
    const b = l(2, 7140)
    expect(a.waitShare).toBeCloseTo(5 / 35)
    expect(b.waitShare).toBeCloseTo(2 / 7142)
    expect(a.waitShare / b.waitShare).toBeGreaterThan(400)
    expect(a.waitShare + a.runShare).toBeCloseTo(1)
    expect(b.waitShare + b.runShare).toBeCloseTo(1)
  })

  test('nothing is clamped: a lopsided pair keeps its true shares', () => {
    expect(l(1000, 1).waitShare).toBeCloseTo(1000 / 1001)
    expect(l(0.01, 10).waitShare).toBeLessThan(0.01)
  })

  test('a segment under MIN_SHARE is flagged tiny (drawn at a minimum width with a break); fair ones are not', () => {
    expect(l(2, 7140)).toMatchObject({ waitTiny: true, runTiny: false })
    expect(l(7140, 2)).toMatchObject({ waitTiny: false, runTiny: true })
    expect(l(5, 30)).toMatchObject({ waitTiny: false, runTiny: false })
    expect(l(5, 30).waitShare).toBeGreaterThan(MIN_SHARE)
  })

  test('a lone segment fills the bar and is never "tiny"', () => {
    const p = lifecycleOf(job({ status: 'pending', startedAt: null, completedAt: null }), NOW)
    expect(p).toMatchObject({ waitShare: 1, waitTiny: false, runTiny: false })
  })

  test('equal-length zero durations split evenly instead of dividing by zero', () => {
    const z = lifecycleOf(job({ createdAt: at(-10), startedAt: at(-10), completedAt: at(-10) }), NOW)
    expect(z.waitShare).toBe(0.5)
    expect(z.runShare).toBe(0.5)
  })
})

describe('one clock: the card never disagrees with itself (the off-by-one)', () => {
  test('a pending job: "Created 10m10s ago" and "Wait 10m10s" are the same figure', () => {
    const l = lifecycleOf(job({ status: 'pending', startedAt: null, completedAt: null, createdAt: at(-610) }), NOW)
    expect(l.created?.ago).toBe('10m10s ago')
    expect(l.waitText).toBe('10m10s')
  })

  test('a running job: "Started 5m38s ago", the run figure and the caption all agree', () => {
    const l = lifecycleOf(job({ status: 'running', completedAt: null, startedAt: at(-338) }), NOW)
    expect(l.started?.ago).toBe('5m38s ago')
    expect(l.runText).toBe('5m38s')
    expect(l.end.caption).toBe('Running for 5m38s')
  })

  test('the same job read one second later moves every figure by one second, together', () => {
    const j = job({ status: 'running', completedAt: null, startedAt: at(-338), createdAt: at(-350) })
    const a = lifecycleOf(j, NOW)
    const b = lifecycleOf(j, NOW + 1000)
    expect([a.created?.ago, a.started?.ago, a.runText]).toEqual(['5m50s ago', '5m38s ago', '5m38s'])
    expect([b.created?.ago, b.started?.ago, b.runText]).toEqual(['5m51s ago', '5m39s ago', '5m39s'])
  })
})

describe('F4: a finished job with no recorded end does not "run" forever', () => {
  test('completed, started, no completed_at: the run time is unknown, and stays unknown as time passes', () => {
    const j = job({ status: 'completed', completedAt: null })
    const a = lifecycleOf(j, NOW)
    const later = lifecycleOf(j, NOW + 3_600_000)
    expect(a).toMatchObject({ runMs: null, runUnknown: true, runText: '—', runShare: 0, runOpen: false })
    expect(later.runMs).toBeNull()
    expect(later.text).toBe('Waited 5s, ran for an unknown time, then completed.')
    expect(a.text).toBe(later.text)
    expect(a.end.at).toBeNull()
  })

  test('failed with no completed_at but dead-lettered uses the dead-letter time as the end', () => {
    const l = lifecycleOf(job({ status: 'failed', completedAt: null, deadLetteredAt: at(-60) }), NOW)
    expect(l.runUnknown).toBe(false)
    expect(l.runMs).toBe(35_000)
  })

  test('cancelled, never started, no end recorded: the wait is unknown too, not growing', () => {
    const l = lifecycleOf(job({ status: 'cancelled', startedAt: null, completedAt: null }), NOW)
    expect(l.waitMs).toBeNull()
    expect(lifecycleOf(job({ status: 'cancelled', startedAt: null, completedAt: null }), NOW + 3_600_000).waitMs).toBeNull()
  })
})
