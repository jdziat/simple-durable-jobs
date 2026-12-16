import { describe, expect, test } from 'vitest'
import { AGE_DANGER_AFTER_SEC, AGE_WARN_AFTER_SEC, ageHeatLevel, ageLevelFor, ageRuleFor } from './ageHeat'

describe('ageHeatLevel', () => {
  test('maps below warn to neutral', () => {
    expect(ageHeatLevel(119, 120, 600)).toBe('neutral')
  })

  test('maps warn boundary and middle range to warn', () => {
    expect(ageHeatLevel(120, 120, 600)).toBe('warn')
    expect(ageHeatLevel(300, 120, 600)).toBe('warn')
  })

  test('maps danger boundary and above to danger', () => {
    expect(ageHeatLevel(600, 120, 600)).toBe('danger')
    expect(ageHeatLevel(601, 120, 600)).toBe('danger')
  })

  test('defaults are the shared constants', () => {
    expect(ageHeatLevel(AGE_WARN_AFTER_SEC)).toBe('warn')
    expect(ageHeatLevel(AGE_DANGER_AFTER_SEC)).toBe('danger')
    expect(ageHeatLevel(AGE_WARN_AFTER_SEC - 1)).toBe('neutral')
  })
})

describe('ageLevelFor: one mapping for pending and running (D9)', () => {
  const min = 60
  const hour = 3600

  test('pending: neutral under 2m, amber from 2m, red from 10m', () => {
    expect(ageLevelFor('pending', 119)).toBe('neutral')
    expect(ageLevelFor('pending', 2 * min)).toBe('warn')
    expect(ageLevelFor('pending', 10 * min)).toBe('danger')
  })

  test('running: neutral under 30m, amber from 30m, never red before 6h', () => {
    expect(ageLevelFor('running', 29 * min)).toBe('neutral')
    expect(ageLevelFor('running', 30 * min)).toBe('warn')
    expect(ageLevelFor('running', 119 * min)).toBe('warn') // the 1h59m job in the seed is amber, not red
    expect(ageLevelFor('running', 6 * hour - 1)).toBe('warn')
    expect(ageLevelFor('running', 6 * hour)).toBe('danger')
  })

  test('every other status is neutral at any age', () => {
    for (const s of ['completed', 'failed', 'dead-lettered', 'cancelled', 'paused', 'waiting', 'retrying']) {
      expect(ageLevelFor(s, 100 * hour)).toBe('neutral')
    }
  })

  test('the rule text names its thresholds', () => {
    expect(ageRuleFor('running').note).toMatch(/30 minutes.*6 hours/)
    expect(ageRuleFor('pending').note).toMatch(/2 minutes.*10 minutes/)
    expect(ageRuleFor('completed').note).toBe('')
  })
})
