import { describe, expect, test } from 'vitest'
import {
  ariaSortFor,
  boundaryKey,
  countdownText,
  filterSchedules,
  healthOf,
  healthText,
  healthTitle,
  healthTone,
  lastRunText,
  newlyDue,
  nextRunLabel,
  nextSort,
  parseScheduledQuery,
  scheduledHash,
  SORT_CHOICES,
  sortSelect,
  sortSchedules,
  SORT_KEYS,
  toScheduleRow,
  type ScheduleRow,
  hasAnyLastRun,
  scheduleJobsHref,
} from './scheduledModel'

const NOW = 1_800_000_000_000

function row(over: Partial<ScheduleRow> = {}): ScheduleRow {
  return { name: 'cleanup', schedule: '*/5 * * * *', queue: 'maintenance', nextRun: NOW + 60_000, lastRun: null, expectedLastRun: null, missedFires: 0, health: 'ok', ...over }
}

describe('toScheduleRow', () => {
  test('maps timestamps to epoch ms and the int64 miss count to a number', () => {
    const r = toScheduleRow({
      name: 'n', schedule: 's', queue: 'q', overdue: true, neverFires: false, missedFires: 3n,
      nextRun: { toDate: () => new Date(NOW) }, lastRun: { toDate: () => new Date(NOW - 1000) }, expectedLastRun: { toDate: () => new Date(NOW - 2000) },
    })
    expect(r).toMatchObject({ nextRun: NOW, lastRun: NOW - 1000, expectedLastRun: NOW - 2000, missedFires: 3, health: 'overdue' })
  })

  test('absent or invalid timestamps are null, never 1970', () => {
    const r = toScheduleRow({ name: 'n', schedule: 's', queue: 'q', overdue: false, neverFires: true, missedFires: 0, nextRun: undefined, lastRun: { toDate: () => new Date('x') } })
    expect(r.nextRun).toBeNull()
    expect(r.lastRun).toBeNull()
  })
})

describe('health', () => {
  test('never fires beats overdue; overdue beats ok', () => {
    expect(healthOf({ overdue: true, neverFires: true })).toBe('never')
    expect(healthOf({ overdue: true, neverFires: false })).toBe('overdue')
    expect(healthOf({ overdue: false, neverFires: false })).toBe('ok')
  })

  test('words, with the miss count only when there is one', () => {
    expect(healthText(row())).toBe('On track')
    expect(healthText(row({ health: 'overdue', missedFires: 0 }))).toBe('Overdue')
    expect(healthText(row({ health: 'overdue', missedFires: 3 }))).toBe('Overdue · 3 missed')
    expect(healthText(row({ health: 'never' }))).toBe('Never fires')
  })

  test('a configuration fault is danger, a stalled scheduler is warn, healthy is neutral', () => {
    expect(healthTone('never')).toBe('danger')
    expect(healthTone('overdue')).toBe('warn')
    expect(healthTone('ok')).toBe('neutral')
  })

  test('only an unhealthy schedule has a tooltip, and it names what was expected', () => {
    const abs = (n: number) => `T${n}`
    expect(healthTitle(row(), abs)).toBeUndefined()
    expect(healthTitle(row({ health: 'overdue', missedFires: 2, expectedLastRun: 7 }), abs)).toBe('Expected T7 · 2 missed: the scheduler or worker may not be running')
    expect(healthTitle(row({ health: 'overdue', missedFires: 2 }), abs)).toBe('2 missed: the scheduler or worker may not be running')
    expect(healthTitle(row({ health: 'never' }), abs)).toContain('not a worker fault')
  })
})

describe('countdown', () => {
  test('counts down to the boundary', () => {
    expect(countdownText(NOW + 299_000, NOW)).toBe('in 4m59s')
    expect(countdownText(NOW + 1000, NOW)).toBe('in 1s')
    expect(countdownText(NOW + 3_660_000, NOW)).toBe('in 1h1m')
    expect(countdownText(NOW + 2 * 86_400_000, NOW)).toBe('in 2d')
  })

  test('at the boundary and after it, it says due now, never "in 0s"', () => {
    expect(countdownText(NOW, NOW)).toBe('due now')
    expect(countdownText(NOW - 4000, NOW)).toBe('due now')
  })

  test('no future boundary is a dash', () => {
    expect(countdownText(null, NOW)).toBe('—')
  })

  test('last run: how long ago, or a dash when it has not fired', () => {
    expect(lastRunText(NOW - 125_000, NOW)).toBe('2m5s ago')
    expect(lastRunText(null, NOW)).toBe('never run')
  })
})

describe('nextRunLabel', () => {
  const hm = (ms: number) => `T${ms}`
  const abs = (ms: number) => `A${ms}`

  test('a healthy schedule counts down and names the time', () => {
    expect(nextRunLabel(row({ nextRun: NOW + 120_000 }), NOW, hm, abs)).toBe(`in 2m0s · A${NOW + 120_000}`)
  })

  test('an overdue schedule says what it owes (the boundary it missed), never "in 22m"', () => {
    const r = row({ health: 'overdue', missedFires: 3, expectedLastRun: NOW - 3_600_000, nextRun: NOW + 22 * 60_000 })
    expect(nextRunLabel(r, NOW, hm, abs)).toBe(`due T${NOW - 3_600_000} (3 missed)`)
  })

  test('overdue without a miss count or an expected time still never reads as a countdown', () => {
    expect(nextRunLabel(row({ health: 'overdue', missedFires: 0, expectedLastRun: null, nextRun: NOW + 5000 }), NOW, hm, abs)).toBe(`due T${NOW + 5000}`)
    expect(nextRunLabel(row({ health: 'overdue', expectedLastRun: null, nextRun: null }), NOW, hm, abs)).toBe('overdue')
  })

  test('no future boundary is a dash', () => {
    expect(nextRunLabel(row({ health: 'never', nextRun: null }), NOW, hm, abs)).toBe('—')
  })
})

describe('newlyDue: refresh once per passed boundary', () => {
  const rows = [row({ name: 'a', nextRun: NOW - 1000 }), row({ name: 'b', nextRun: NOW + 5000 }), row({ name: 'c', nextRun: null, health: 'never' })]

  test('only a boundary that has passed counts; no next run never does', () => {
    expect(newlyDue(rows, NOW, new Set())).toEqual([boundaryKey(rows[0])])
  })

  test('a boundary already refreshed for is not reported again, but the next one is', () => {
    const seen = new Set([boundaryKey(rows[0])])
    expect(newlyDue(rows, NOW, seen)).toEqual([])
    const moved = [row({ name: 'a', nextRun: NOW - 500 })]
    expect(newlyDue(moved, NOW, seen)).toEqual([boundaryKey(moved[0])])
  })

  test('exactly at the boundary is due', () => {
    expect(newlyDue([row({ nextRun: NOW })], NOW, new Set())).toHaveLength(1)
  })
})

describe('filter', () => {
  const rows = [
    row({ name: 'Cleanup', queue: 'maintenance' }),
    row({ name: 'digest', queue: 'emails', health: 'overdue', missedFires: 1 }),
    row({ name: 'broken', queue: 'emails', health: 'never', nextRun: null }),
  ]

  test('name and queue are case-insensitive substrings', () => {
    expect(filterSchedules(rows, { name: 'CLEAN', queue: '', health: '' }).map((r) => r.name)).toEqual(['Cleanup'])
    expect(filterSchedules(rows, { name: '', queue: 'mail', health: '' }).map((r) => r.name)).toEqual(['digest', 'broken'])
  })

  test('attention keeps overdue and never-fires, drops healthy ones', () => {
    expect(filterSchedules(rows, { name: '', queue: '', health: 'attention' }).map((r) => r.name)).toEqual(['digest', 'broken'])
  })

  test('filters combine', () => {
    expect(filterSchedules(rows, { name: 'dig', queue: 'emails', health: 'attention' }).map((r) => r.name)).toEqual(['digest'])
    expect(filterSchedules(rows, { name: 'cleanup', queue: '', health: 'attention' })).toEqual([])
  })
})

describe('sort', () => {
  const rows = [
    row({ name: 'b', nextRun: NOW + 2000, lastRun: NOW - 100 }),
    row({ name: 'a', nextRun: NOW + 1000, lastRun: null }),
    row({ name: 'c', nextRun: null, health: 'never', lastRun: NOW - 500 }),
  ]
  const names = (key: Parameters<typeof sortSchedules>[1], dir: 'asc' | 'desc') => sortSchedules(rows, key, dir).map((r) => r.name)

  test('next run: soonest first; a schedule with no next run is last in BOTH directions', () => {
    expect(names('nextRun', 'asc')).toEqual(['a', 'b', 'c'])
    expect(names('nextRun', 'desc')).toEqual(['b', 'a', 'c'])
  })

  test('last run: a schedule that never fired is last in both directions', () => {
    expect(names('lastRun', 'asc')).toEqual(['c', 'b', 'a'])
    expect(names('lastRun', 'desc')).toEqual(['b', 'c', 'a'])
  })

  test('health: never fires, then overdue, then healthy', () => {
    const mixed = [row({ name: 'ok' }), row({ name: 'late', health: 'overdue' }), row({ name: 'dead', health: 'never' })]
    expect(sortSchedules(mixed, 'health', 'asc').map((r) => r.name)).toEqual(['dead', 'late', 'ok'])
  })

  test('name, both ways', () => {
    expect(names('name', 'asc')).toEqual(['a', 'b', 'c'])
    expect(names('name', 'desc')).toEqual(['c', 'b', 'a'])
  })

  test('aria-sort and header clicks', () => {
    expect(ariaSortFor('nextRun', { sort: 'nextRun', dir: 'asc' })).toBe('ascending')
    expect(ariaSortFor('nextRun', { sort: 'nextRun', dir: 'desc' })).toBe('descending')
    expect(ariaSortFor('name', { sort: 'nextRun', dir: 'asc' })).toBe('none')
    expect(nextSort({ sort: 'nextRun', dir: 'asc' }, 'nextRun')).toEqual({ sort: 'nextRun', dir: 'desc' })
    expect(nextSort({ sort: 'nextRun', dir: 'desc' }, 'name')).toEqual({ sort: 'name', dir: 'asc' })
  })
})

describe('the phone sort Select represents any applied sort', () => {
  test('a standard sort selects its own choice and adds nothing', () => {
    expect(sortSelect({ sort: 'nextRun', dir: 'asc' })).toEqual({ value: 'nextRun:asc', options: SORT_CHOICES })
  })

  test('a header-chosen pair that is not a standard choice is added, named, and selected', () => {
    const s = sortSelect({ sort: 'name', dir: 'desc' })
    expect(s.value).toBe('name:desc')
    expect(s.options).toHaveLength(SORT_CHOICES.length + 1)
    expect(s.options.at(-1)).toEqual({ value: 'name:desc', label: 'Name, descending' })
    expect(sortSelect({ sort: 'lastRun', dir: 'asc' }).options.at(-1)?.label).toBe('Last run, ascending')
  })

  test('every sort the URL can carry is representable', () => {
    for (const sort of SORT_KEYS) for (const dir of ['asc', 'desc'] as const) {
      const s = sortSelect({ sort, dir })
      expect(s.options.map((o) => o.value)).toContain(s.value)
    }
  })
})

describe('URL', () => {
  test('default view is a bare hash', () => {
    expect(scheduledHash({ name: '', queue: '', health: '', sort: 'nextRun', dir: 'asc' })).toBe('#/scheduled')
  })

  test('round-trips every field', () => {
    const view = { name: 'clean', queue: 'maint', health: 'attention' as const, sort: 'name' as const, dir: 'desc' as const }
    expect(scheduledHash(view)).toBe('#/scheduled?name=clean&queue=maint&health=attention&sort=name%3Adesc')
    expect(parseScheduledQuery(scheduledHash(view))).toEqual(view)
  })

  test('a non-default direction on the default column is kept', () => {
    expect(scheduledHash({ name: '', queue: '', health: '', sort: 'nextRun', dir: 'desc' })).toBe('#/scheduled?sort=nextRun%3Adesc')
  })

  test('garbage never throws and falls back to the default', () => {
    expect(parseScheduledQuery('#/scheduled?health=zzz&sort=what:up')).toEqual({ name: '', queue: '', health: '', sort: 'nextRun', dir: 'asc' })
    expect(parseScheduledQuery(undefined as unknown as string).sort).toBe('nextRun')
  })
})

describe('the Last run column and the jobs link', () => {
  test('the Last run column exists only when some schedule has fired', () => {
    expect(hasAnyLastRun([row({ lastRun: null }), row({ lastRun: null })])).toBe(false)
    expect(hasAnyLastRun([row({ lastRun: null }), row({ lastRun: NOW - 1000 })])).toBe(true)
    expect(hasAnyLastRun([])).toBe(false)
  })

  test('a schedule links to the jobs of its type in its queue (the name IS the type it enqueues)', () => {
    expect(scheduleJobsHref({ name: 'daily-report', queue: 'emails' })).toBe('#/jobs?all=1&queue=emails&type=daily-report')
    expect(scheduleJobsHref({ name: 'cleanup', queue: '' })).toBe('#/jobs?all=1&type=cleanup')
  })
})
