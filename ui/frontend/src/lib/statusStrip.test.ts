import { describe, expect, test } from 'vitest'
import { deriveStatusStrip, failureRateTitle, FAILURE_RATE_NOTE, formatAge, isStale, staleChipText, POLL_INTERVAL_MS, STALE_AFTER_MS, type StatusHealth } from './statusStrip'
import { AGE_DANGER_AFTER_SEC, AGE_WARN_AFTER_SEC, ageHeatLevel } from './ageHeat'
import type { StatsSnapshot } from './stores/stats.svelte'

const NOW = 1_800_000_000_000
const FRESH: StatusHealth = { error: false, lastUpdated: NOW - 1000 }

function snap(over: Partial<StatsSnapshot> = {}): StatsSnapshot {
  return {
    totalPending: 0, totalRunning: 0, totalCompleted: 0, totalFailed: 0, totalPaused: 0,
    totalRetrying: 0, totalWaiting: 0, totalCancelled: 0, activeWorkers: 2, oldestPendingAt: null, queues: [], ...over,
  }
}

const ids = (strip: { chips: Array<{ id: string }> }) => strip.chips.map(c => c.id)

describe('deriveStatusStrip', () => {
  test('stats not loaded renders nothing, not zero', () => {
    expect(deriveStatusStrip(null, NOW, { error: false, lastUpdated: 0 })).toEqual({ state: 'unavailable', chips: [] })
    expect(deriveStatusStrip(null, NOW, { error: true, lastUpdated: 0 })).toEqual({ state: 'unavailable', chips: [] })
  })

  test('fresh data with nothing wrong is calm', () => {
    expect(deriveStatusStrip(snap({ totalCompleted: 10 }), NOW, FRESH)).toEqual({ state: 'calm', chips: [] })
  })

  test('failed chip links to the failed filter, keeps its word and names the count', () => {
    const strip = deriveStatusStrip(snap({ totalFailed: 7, totalCompleted: 93 }), NOW, FRESH)
    expect(strip.state).toBe('attention')
    const failed = strip.chips.find(c => c.id === 'failed')
    expect(failed).toMatchObject({ href: '#/jobs?status=failed', label: '7 failed', short: '7 failed', tone: 'danger', stale: false })
    expect(failed?.name).toContain('7 failed jobs')
  })

  test('singular noun for one failure', () => {
    expect(deriveStatusStrip(snap({ totalFailed: 1 }), NOW, FRESH).chips[0].name).toContain('1 failed job')
  })

  test('failure rate only appears with failures and its title says what it measures', () => {
    expect(deriveStatusStrip(snap({ totalCompleted: 50 }), NOW, FRESH).chips).toHaveLength(0)
    const rate = deriveStatusStrip(snap({ totalFailed: 7, totalCompleted: 93 }), NOW, FRESH).chips.find(c => c.id === 'failure-rate')
    expect(rate?.label).toBe('7.00% fleet fail rate · lifetime')
    expect(rate?.short).toBe('7.00% fail rate')
    expect(rate?.title).toBe('Lifetime failed / total: 7 of 100 finished jobs (completed + failed + cancelled)')
  })

  test('failure rate counts cancelled as finished and uses one decimal at 10%+', () => {
    const rate = deriveStatusStrip(snap({ totalFailed: 20, totalCompleted: 60, totalCancelled: 20 }), NOW, FRESH).chips.find(c => c.id === 'failure-rate')
    expect(rate?.short).toBe('20.0% fail rate')
  })

  test('oldest pending severity is exactly ageHeatLevel: neutral, amber, red', () => {
    const at = (sec: number) => snap({ oldestPendingAt: NOW - sec * 1000 })
    expect(deriveStatusStrip(at(AGE_WARN_AFTER_SEC - 1), NOW, FRESH)).toEqual({ state: 'calm', chips: [] })
    expect(deriveStatusStrip(at(AGE_WARN_AFTER_SEC), NOW, FRESH).chips[0]).toMatchObject({ id: 'oldest-pending', tone: 'warn', href: '#/queues' })
    expect(deriveStatusStrip(at(AGE_DANGER_AFTER_SEC - 1), NOW, FRESH).chips[0].tone).toBe('warn')
    expect(deriveStatusStrip(at(AGE_DANGER_AFTER_SEC), NOW, FRESH).chips[0].tone).toBe('danger')
    for (const sec of [30, 120, 300, 600, 7140]) {
      const level = ageHeatLevel(sec)
      const chip = deriveStatusStrip(at(sec), NOW, FRESH).chips[0]
      expect(chip?.tone ?? 'neutral').toBe(level === 'danger' ? 'danger' : level === 'warn' ? 'warn' : 'neutral')
    }
  })

  test('oldest pending formats hours and minutes, keeps "old", and links to queues', () => {
    const chip = deriveStatusStrip(snap({ oldestPendingAt: NOW - (3600 + 59 * 60) * 1000 }), NOW, FRESH).chips[0]
    expect(chip.label).toBe('oldest pending 1h59m')
    expect(chip.short).toBe('oldest 1h59m')
    expect(chip.name).toContain('1h59m')
  })

  test('no oldest-pending timestamp yields no age chip', () => {
    const strip = deriveStatusStrip(snap({ totalFailed: 2, totalCompleted: 8 }), NOW, FRESH)
    expect(ids(strip)).toEqual(['failed', 'failure-rate'])
  })

  test('chip order is no-workers, failed, rate, oldest', () => {
    const strip = deriveStatusStrip(
      snap({ activeWorkers: 0, totalPending: 4, totalFailed: 3, totalCompleted: 7, oldestPendingAt: NOW - 600_000 }), NOW, FRESH)
    expect(ids(strip)).toEqual(['no-workers', 'failed', 'failure-rate', 'oldest-pending'])
  })
})

describe('worker health', () => {
  const OLD = NOW - 120_000
  test('claimable backlog older than the grace with no workers raises an amber chip to queues', () => {
    const strip = deriveStatusStrip(snap({ activeWorkers: 0, totalPending: 5, oldestPendingAt: OLD }), NOW, FRESH)
    expect(strip.state).toBe('attention')
    expect(strip.chips[0]).toMatchObject({ id: 'no-workers', tone: 'warn', label: 'No workers', short: 'No workers', href: '#/queues' })
  })

  test('a job enqueued a moment ago is within the grace: idle healthy workers have not polled yet', () => {
    expect(deriveStatusStrip(snap({ activeWorkers: 0, totalPending: 1, oldestPendingAt: NOW - 5_000 }), NOW, FRESH).state).toBe('calm')
  })

  test('FALSE-POSITIVE GUARD: pending jobs that are not claimable (future-scheduled or paused-queue) never raise No workers', () => {
    // oldestPendingAt is null when nothing is dequeue-eligible, even though totalPending > 0.
    expect(deriveStatusStrip(snap({ activeWorkers: 0, totalPending: 4 }), NOW, FRESH).state).toBe('calm')
  })

  test('FALSE-POSITIVE GUARD: retrying jobs waiting out a backoff are not a missing worker', () => {
    expect(deriveStatusStrip(snap({ activeWorkers: 0, totalRetrying: 3 }), NOW, FRESH).state).toBe('calm')
  })

  test('running jobs with no workers are red: they are claimed by nobody alive', () => {
    expect(deriveStatusStrip(snap({ activeWorkers: 0, totalRunning: 2 }), NOW, FRESH).chips[0]).toMatchObject({ id: 'no-workers', tone: 'danger' })
  })

  test('a backlog that has aged into red makes the chip red', () => {
    const strip = deriveStatusStrip(snap({ activeWorkers: 0, totalPending: 1, oldestPendingAt: NOW - 700_000 }), NOW, FRESH)
    expect(strip.chips[0]).toMatchObject({ id: 'no-workers', tone: 'danger' })
  })

  test('All clear is impossible with zero workers and an old claimable backlog', () => {
    expect(deriveStatusStrip(snap({ activeWorkers: 0, totalPending: 1, oldestPendingAt: OLD }), NOW, FRESH).state).not.toBe('calm')
  })

  test('zero workers with nothing to do is calm; paused and completed jobs are not a backlog', () => {
    expect(deriveStatusStrip(snap({ activeWorkers: 0, totalCompleted: 9, totalPaused: 3 }), NOW, FRESH).state).toBe('calm')
  })

  test('workers present means no chip', () => {
    expect(deriveStatusStrip(snap({ activeWorkers: 1, totalPending: 100, totalRunning: 1 }), NOW, FRESH).state).toBe('calm')
  })
})

describe('stale data is never presented as current', () => {
  test('threshold is three poll intervals', () => {
    expect(STALE_AFTER_MS).toBe(3 * POLL_INTERVAL_MS)
    expect(isStale({ error: false, lastUpdated: NOW - STALE_AFTER_MS }, NOW)).toBe(false)
    expect(isStale({ error: false, lastUpdated: NOW - STALE_AFTER_MS - 1 }, NOW)).toBe(true)
  })

  test('old data with no chips is stale, not "calm"', () => {
    const strip = deriveStatusStrip(snap({ totalCompleted: 10 }), NOW, { error: false, lastUpdated: NOW - 60_000 })
    expect(strip).toEqual({ state: 'stale', chips: [], staleForMs: 60_000 })
  })

  test('error after a success keeps the last-known chips, flagged stale in their names', () => {
    const strip = deriveStatusStrip(snap({ totalFailed: 7, totalCompleted: 93 }), NOW, { error: true, lastUpdated: NOW - 2000 })
    expect(strip.state).toBe('stale')
    expect(ids(strip)).toEqual(['failed', 'failure-rate'])
    for (const chip of strip.chips) {
      expect(chip.stale).toBe(true)
      expect(chip.name).toContain('stale')
    }
  })

  test('error with a calm last snapshot is stale, not "All clear"', () => {
    const strip = deriveStatusStrip(snap(), NOW, { error: true, lastUpdated: NOW - 2000 })
    expect(strip.state).toBe('stale')
  })

  test('fresh chips are not flagged stale', () => {
    const strip = deriveStatusStrip(snap({ totalFailed: 1 }), NOW, FRESH)
    expect(strip.chips[0].stale).toBe(false)
    expect(strip.chips[0].name).not.toContain('stale')
  })

  test('a snapshot present with lastUpdated 0 and an error reports an unknown age as plain stale', () => {
    expect(deriveStatusStrip(snap(), NOW, { error: true, lastUpdated: 0 })).toMatchObject({ state: 'stale', staleForMs: 0 })
  })
})

describe('formatAge', () => {
  test.each([[42_000, '42s'], [303_000, '5m3s'], [7_140_000, '1h59m'], [3 * 86_400_000, '3d'], [-5, '0s']])('%d -> %s', (ms, out) => {
    expect(formatAge(ms)).toBe(out)
  })
})

describe('the header chip while stale', () => {
  test('one compact chip: "Stale" and how long, in the same compact age as the other chips', () => {
    expect(staleChipText(8000)).toBe('Stale 8s')
    expect(staleChipText(125_000)).toBe('Stale 2m5s')
    expect(staleChipText(0)).toBe('Stale')
  })

  test('the title helper builds that same sentence for any queue', () => {
    expect(failureRateTitle(3, 1200)).toBe('Lifetime failed / total: 3 of 1,200 finished jobs (completed + failed + cancelled)')
  })

  test('the failure-rate note says lifetime and names the denominator', () => {
    expect(FAILURE_RATE_NOTE).toContain('Lifetime')
    expect(FAILURE_RATE_NOTE).toContain('completed + failed + cancelled')
  })
})
