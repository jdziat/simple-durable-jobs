import { describe, expect, test } from 'vitest'
import { ageIsLive, ageThresholds, createdLabel, idLabel, displayStatus, isFailedStatus, overflowActions, primaryAction, selectLabel, truncate } from './jobsRows'

const job = (status: string, dead = false) => ({ status, deadLetteredAt: dead ? new Date() : null })

describe('primaryAction', () => {
  test.each([
    ['failed', false, 'retry'],
    ['failed', true, 'requeue'],
    ['pending', false, 'pause'],
    ['running', false, 'pause'],
    ['paused', false, 'resume'],
    ['completed', false, null],
    ['cancelled', false, null],
    ['waiting', false, null],
  ])('%s (dead-lettered=%s) -> %s', (status, dead, expected) => {
    expect(primaryAction(job(status, dead))).toBe(expected)
  })

  test('a running job can be cancelled from the menu, everything can be deleted', () => {
    expect(overflowActions(job('running'))).toEqual(['cancel', 'delete'])
    expect(overflowActions(job('failed'))).toEqual(['delete'])
  })
})

describe('row presentation', () => {
  test('dead-lettered wins over the stored failed status', () => {
    expect(displayStatus(job('failed', true))).toBe('dead-lettered')
    expect(isFailedStatus(job('failed'))).toBe(true)
    expect(isFailedStatus(job('completed'))).toBe(false)
  })

  test('age is colour-coded only for pending and running jobs', () => {
    expect(ageIsLive(job('pending'))).toBe(true)
    expect(ageIsLive(job('running'))).toBe(true)
    for (const s of ['completed', 'failed', 'cancelled', 'paused']) expect(ageIsLive(job(s))).toBe(false)
    expect(ageIsLive(job('failed', true))).toBe(false)
  })

  test('the checkbox name carries the type and the short id', () => {
    expect(selectLabel({ id: '0123456789abcdef', type: 'SendEmail' })).toBe('Select SendEmail 0123…cdef')
  })

  test('created label is a clock time today and a dated one otherwise', () => {
    const now = new Date(2026, 11, 4, 12, 0, 0).getTime()
    expect(createdLabel(null, now)).toBe('—')
    expect(createdLabel(new Date(2026, 11, 4, 9, 5, 7), now)).toMatch(/09:05:07/)
    expect(createdLabel(new Date(2026, 11, 2, 9, 5, 7), now)).toMatch(/Dec/)
  })

  test('truncate keeps short strings and ellipsises long ones to the limit', () => {
    expect(truncate('short', 10)).toBe('short')
    expect(truncate('x'.repeat(100), 10)).toHaveLength(10)
  })
})

describe('ageThresholds (D6)', () => {
  test('a healthy running job is not amber: it only heats after 30 minutes, red after 6 hours', () => {
    const t = ageThresholds(job('running'))
    expect(t).toMatchObject({ heat: true, warn: 1800, danger: 21600 })
    expect(t.note).toMatch(/30 minutes/)
  })

  test('pending uses the shared levels (no override); finished jobs are neutral', () => {
    const t = ageThresholds(job('pending'))
    expect(t.heat).toBe(true)
    expect(t.warn).toBeUndefined()
    expect(t.danger).toBeUndefined()
    for (const s of ['completed', 'failed', 'cancelled', 'paused']) expect(ageThresholds(job(s)).heat).toBe(false)
  })
})

describe('idLabel (D8)', () => {
  test('ids that share a prefix stay distinguishable', () => {
    const a = idLabel('00000000-0000-4000-8000-000000000001')
    const b = idLabel('00000000-0000-4000-8000-000000000002')
    expect(a).not.toBe(b)
    expect(a).toBe('0000…0001')
    expect(idLabel('short')).toBe('short')
  })
})
