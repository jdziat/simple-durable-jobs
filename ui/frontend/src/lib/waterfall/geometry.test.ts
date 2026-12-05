import { describe, expect, test } from 'vitest'
import {
  fanOutStatus, barCoords, barPercent, buildRows, markerShape, pendingMarkerX, noStartLabelX, NO_START_LABEL_PX, ongoingLayout, MARKER_HALF, NO_START_PAD, NO_START_LABEL, SCALE_NOTE, computeDomain, connectorStarts, filterRows, formatDuration, jobDurationMs,
  layoutFor, makeScale, MIN_BAR_WIDTH, MIN_TIMELINE_WIDTH, ONGOING_BAR_MAX_WIDTH, ONGOING_BAR_MIN_WIDTH,
  responsiveLabelWidth, summarize, summaryText, tickStep, ticks, xForTime, type JobLike,
} from './geometry'

const NOW = Date.parse('2026-12-04T12:00:00Z')
const t = (offsetSec: number) => ({ toDate: () => new Date(NOW + offsetSec * 1000) })
const job = (id: string, status: string, over: Partial<JobLike> = {}): JobLike => ({ id, status, fanOutIndex: 0, createdAt: t(-100), ...over })

describe('buildRows', () => {
  test('root, then each fan-out header with its children by index, then loose children', () => {
    const root = job('r', 'running')
    const fo = [{ id: 'f2', createdAt: t(-20) }, { id: 'f1', createdAt: t(-50) }]
    const kids = [
      job('a2', 'pending', { fanOutId: 'f1', fanOutIndex: 2 }),
      job('a1', 'completed', { fanOutId: 'f1', fanOutIndex: 1 }),
      job('b1', 'failed', { fanOutId: 'f2', fanOutIndex: 0 }),
      job('loose', 'completed'),
    ]
    const rows = buildRows(root, fo, kids)
    expect(rows.map((r) => r.key)).toEqual(['root:r', 'fanout:f1', 'job:a1', 'job:a2', 'fanout:f2', 'job:b1', 'job:loose'])
    expect(rows.map((r) => r.level)).toEqual([1, 2, 3, 3, 2, 3, 2])
  })

  test('a fan-out with no children still gets its header', () => {
    const rows = buildRows(job('r', 'running'), [{ id: 'f', createdAt: t(0) }], [])
    expect(rows.map((r) => r.kind)).toEqual(['root', 'fanout'])
  })
})

describe('filterRows', () => {
  const root = job('r', 'running')
  const fo = [{ id: 'f1', createdAt: t(-50) }, { id: 'f2', createdAt: t(-20) }]
  const kids = [
    job('a1', 'completed', { fanOutId: 'f1' }),
    job('b1', 'failed', { fanOutId: 'f2' }),
    job('b2', 'completed', { fanOutId: 'f2', fanOutIndex: 1 }),
    job('loose', 'failed'),
  ]
  const rows = buildRows(root, fo, kids)

  test('keeps the root, matching jobs and only the headers of groups that still have a match', () => {
    expect(filterRows(rows, (j) => j.status === 'failed').map((r) => r.key)).toEqual(['root:r', 'fanout:f2', 'job:b1', 'job:loose'])
  })

  test('no match leaves the root alone', () => {
    expect(filterRows(rows, () => false).map((r) => r.key)).toEqual(['root:r'])
  })

  test('a header is emitted once for several matches', () => {
    expect(filterRows(rows, (j) => j.id.startsWith('b')).map((r) => r.key)).toEqual(['root:r', 'fanout:f2', 'job:b1', 'job:b2'])
  })
})

describe('computeDomain', () => {
  test('spans creation to the latest end; a running job extends to now', () => {
    const root = job('r', 'running', { createdAt: t(-60), startedAt: t(-60) })
    const d = computeDomain(root, [job('c', 'completed', { createdAt: t(-50), startedAt: t(-50), completedAt: t(-20) })], NOW)
    expect(d).toEqual({ start: NOW - 60_000, end: NOW, focused: false })
  })

  test('one very long running job focuses the axis on the finished work', () => {
    const root = job('r', 'running', { createdAt: t(-7200), startedAt: t(-7200) })
    const done = job('c', 'completed', { createdAt: t(-7200), startedAt: t(-7200), completedAt: t(-7190) })
    const d = computeDomain(root, [done], NOW)
    expect(d.focused).toBe(true)
    expect(d.start).toBeLessThan(NOW - 7190_000 + 1)
    expect(d.end).toBeLessThan(NOW - 7000_000)
  })

  test('a long running job alone does not focus (nothing finished to focus on)', () => {
    const root = job('r', 'running', { createdAt: t(-7200), startedAt: t(-7200) })
    expect(computeDomain(root, [], NOW).focused).toBe(false)
  })

  test('a short outlier gap (under a minute) does not focus', () => {
    const root = job('r', 'running', { createdAt: t(-40), startedAt: t(-40) })
    const done = job('c', 'completed', { createdAt: t(-40), startedAt: t(-40), completedAt: t(-39) })
    expect(computeDomain(root, [done], NOW).focused).toBe(false)
  })
})

describe('scale and bars', () => {
  const domain = { start: NOW - 100_000, end: NOW, focused: false }
  const scale = makeScale(domain, 1000)

  test('time maps linearly inside the plot and clamps outside it', () => {
    expect(xForTime(scale, NOW - 100_000)).toBe(scale.left)
    expect(xForTime(scale, NOW)).toBe(scale.plotEnd)
    expect(xForTime(scale, NOW - 50_000)).toBeCloseTo(scale.left + scale.inner / 2)
    expect(xForTime(scale, NOW + 1e9)).toBe(scale.plotEnd)
    expect(xForTime(scale, NOW - 1e9)).toBe(scale.left)
  })

  test('a job with no start is a point, not a bar', () => {
    const c = barCoords(job('p', 'pending', { createdAt: t(-50) }), scale, NOW)
    expect(c).toMatchObject({ pending: true, ongoing: false, width: 0 })
  })

  test('a finished job spans start to end and never gets thinner than the minimum', () => {
    const c = barCoords(job('d', 'completed', { startedAt: t(-60), completedAt: t(-20) }), scale, NOW)
    expect(c.ongoing).toBe(false)
    expect(c.width).toBeCloseTo(scale.inner * 0.4)
    const blip = barCoords(job('b', 'completed', { startedAt: t(-60), completedAt: t(-59.99) }), scale, NOW)
    expect(blip.width).toBe(MIN_BAR_WIDTH)
  })

  test('ORDINARY axis: an open-ended bar is drawn to its true length, with no break (D1)', () => {
    const c = barCoords(job('o', 'running', { startedAt: t(-90) }), scale, NOW)
    expect(c.ongoing).toBe(true)
    expect(c.broken).toBe(false)
    expect(c.naturalEndX).toBe(scale.plotEnd)
    // 90s of a 100s axis: 90% of the plot, not a stub.
    expect(c.width).toBeCloseTo(scale.inner * 0.9)
  })

  test('FOCUSED axis: an open-ended bar is cut at a cap and says so with a break', () => {
    const focused = makeScale({ start: NOW - 100_000, end: NOW, focused: true }, 1000)
    const c = barCoords(job('o', 'running', { startedAt: t(-90) }), focused, NOW)
    expect(c.ongoing).toBe(true)
    expect(c.broken).toBe(true)
    expect(c.width).toBeGreaterThanOrEqual(ONGOING_BAR_MIN_WIDTH)
    expect(c.width).toBeLessThanOrEqual(ONGOING_BAR_MAX_WIDTH)
    expect(c.width).toBeLessThan(c.naturalEndX - c.x)
  })

  test('a focused-axis ongoing bar that is short anyway is not broken: it is already its true length', () => {
    const focused = makeScale({ start: NOW - 100_000, end: NOW, focused: true }, 1000)
    const c = barCoords(job('o', 'running', { startedAt: t(-3) }), focused, NOW)
    expect(c.broken).toBe(false)
    expect(c.width).toBeCloseTo(((c.naturalEndX - c.x)), 0)
  })

  test('the rule: a bar is never shorter than its real time unless it is flagged broken (both modes)', () => {
    for (const focused of [false, true]) {
      const sc = makeScale({ start: NOW - 100_000, end: NOW, focused }, 1000)
      for (const started of [-95, -60, -30, -5, -1]) {
        const c = barCoords(job('o', 'running', { startedAt: t(started) }), sc, NOW)
        const natural = Math.max(MIN_BAR_WIDTH, c.naturalEndX - c.x)
        if (c.width < natural - 1) expect(c.broken, `focused=${focused} started=${started}`).toBe(true)
      }
    }
  })

  test('an ongoing bar that starts at the right edge still fits its minimum', () => {
    const c = barCoords(job('o', 'running', { startedAt: t(-0.001) }), scale, NOW)
    expect(c.ongoing).toBe(true)
    expect(c.width).toBe(MIN_BAR_WIDTH)
  })

  test('the scale note is plain words, not "focused" jargon', () => {
    expect(SCALE_NOTE).toMatch(/^Scale: finished jobs only\./)
    expect(SCALE_NOTE).toMatch(/slanted break/)
    expect(SCALE_NOTE).not.toMatch(/⋯|···/)
    expect(SCALE_NOTE).not.toMatch(/focus/i)
  })

  test('percent bars stay inside 0..100 for the stacked list', () => {
    for (const j of [job('p', 'pending'), job('d', 'completed', { startedAt: t(-60), completedAt: t(-20) }), job('o', 'running', { startedAt: t(-1) })]) {
      const b = barPercent(j, scale, NOW)
      expect(b.left).toBeGreaterThanOrEqual(0)
      expect(b.left + b.width).toBeLessThanOrEqual(100.0001)
    }
  })

  test('B4: a job with no start time is pinned to the left gutter, never at a time position', () => {
    // Created at the very start, the middle, the very end and far outside the axis: the marker does not move.
    const xs = [-99, -50, 0, 400].map((created) => {
      const c = barCoords(job('p', 'pending', { createdAt: t(created) }), scale, NOW)
      expect(c.pending).toBe(true)
      return pendingMarkerX(scale)
    })
    expect(new Set(xs).size).toBe(1)
    expect(xs[0]).toBe(scale.left + MARKER_HALF + NO_START_PAD)
    // ... which is the left edge of the track, nowhere near the right edge it used to land on.
    expect(xs[0]).toBeLessThan(scale.left + scale.inner * 0.1)
  })

  test('the pinned marker is whole inside the track, and says in words why it has no position', () => {
    expect(pendingMarkerX(scale) - MARKER_HALF).toBeGreaterThanOrEqual(scale.left)
    expect(NO_START_LABEL).toBe('no start time')
  })

  test('the "no start time" label never sits under the fan-out spine, at any spine position, at 1024, 1280 and 1440 widths', () => {
    // The plot width the chart gets at each viewport: the container is the viewport minus the 56px rail and the page's
    // padding, and the label column (layoutFor) takes its share; layoutFor is the one source for the timeline width.
    for (const viewport of [1024, 1280, 1440]) {
      const sc = makeScale({ start: NOW - 100_000, end: NOW, focused: false }, layoutFor(viewport - 56 - 2 * 24 - 2).timelineWidth)
      for (let spine = Math.floor(sc.left); spine <= sc.plotEnd; spine += 1) {
        const x = noStartLabelX(sc, spine)
        if (x === null) continue
        // the label's box [x, x + width] never contains the spine (3px clearance) ...
        expect(spine < x - 2 || spine > x + NO_START_LABEL_PX + 2, `spine ${spine} vs label ${x}`).toBe(true)
        // ... and it still fits inside the plot.
        expect(x + NO_START_LABEL_PX).toBeLessThanOrEqual(sc.plotEnd + 0.001)
      }
    }
  })

  test('the label stays where it was when nothing is near it, and is dropped (not overdrawn) when there is no room', () => {
    const sc = makeScale({ start: NOW - 100_000, end: NOW, focused: false }, 1000)
    const base = pendingMarkerX(sc) + MARKER_HALF + 8
    expect(noStartLabelX(sc, undefined)).toBe(base)
    expect(noStartLabelX(sc, sc.plotEnd - 1)).toBe(base)
    // a spine inside the label's box moves it past the spine
    const moved = noStartLabelX(sc, base + 20)
    expect(moved).toBe(base + 28)
    // a plot so narrow that the moved label would run off it: no label (never an overdrawn one)
    const tight = makeScale({ start: NOW - 100_000, end: NOW, focused: false }, 200)
    const tightBase = pendingMarkerX(tight) + MARKER_HALF + 8
    const spine = tight.plotEnd - NO_START_LABEL_PX + 4 // inside the label's box, and the moved label would pass plotEnd
    expect(spine).toBeGreaterThan(tightBase - 3)
    expect(spine).toBeLessThan(tightBase + NO_START_LABEL_PX + 3)
    expect(noStartLabelX(tight, spine)).toBeNull()
  })

  test('the pin follows the scale (a different width, a focused axis), not the data', () => {
    const wide = makeScale({ start: NOW - 5000, end: NOW, focused: true }, 2000)
    expect(pendingMarkerX(wide)).toBe(wide.left + MARKER_HALF + NO_START_PAD)
  })

  test('a status draws the same shape on the track as in its row', () => {
    expect(markerShape('failed')).toBe('triangle')
    expect(markerShape('pending')).toBe('diamond')
    expect(markerShape('retrying')).toBe('diamond')
    expect(markerShape('cancelled')).toBe('square')
    expect(markerShape('paused')).toBe('bars')
    expect(markerShape('waiting')).toBe('ring')
    expect(markerShape('whatever')).toBe('diamond')
  })

  test('the elapsed label sits after the break and the chevron and tail follow it; no room, no label', () => {
    const focused = makeScale({ start: NOW - 100_000, end: NOW, focused: true }, 1000)
    const c = barCoords(job('o', 'running', { startedAt: t(-90) }), focused, NOW)
    const l = ongoingLayout(c, focused, 14)
    expect(l.breakX).toBe(c.x + c.width)
    expect(l.labelX).toBeGreaterThan(l.breakX)
    expect(l.labelFits).toBe(true)
    expect(l.chevronX).toBeGreaterThan(l.labelX)
    const late = barCoords(job('o', 'running', { startedAt: t(-1) }), focused, NOW)
    expect(ongoingLayout({ ...late, broken: true }, focused, 14).labelFits).toBe(false)
    // An unbroken bar prints nothing beside it.
    expect(ongoingLayout({ ...c, broken: false }, focused, 14).labelFits).toBe(false)
  })

  test('connectors start just left of the earliest child bar', () => {
    const rows = buildRows(job('r', 'running'), [{ id: 'f', createdAt: t(-100) }], [
      job('a', 'completed', { fanOutId: 'f', startedAt: t(-60), completedAt: t(-20) }),
      job('b', 'completed', { fanOutId: 'f', fanOutIndex: 1, startedAt: t(-40), completedAt: t(-10) }),
    ])
    const starts = connectorStarts(rows, scale, NOW)
    expect(starts.get('f')).toBeCloseTo(xForTime(scale, NOW - 60_000) - 8)
  })
})

describe('axis ticks', () => {
  test('a long span never produces more ticks than the width can label', () => {
    const week = makeScale({ start: NOW - 7 * 86_400_000, end: NOW, focused: false }, 800)
    const list = ticks(week)
    expect(list.length).toBeLessThanOrEqual(Math.floor(week.inner / 88))
    expect(list.length).toBeGreaterThan(1)
  })

  test('tick step grows with the span', () => {
    expect(tickStep(10_000, 700)).toBeLessThan(tickStep(3_600_000, 700))
  })

  test('ticks sit inside the plot', () => {
    const s = makeScale({ start: NOW - 90_000, end: NOW, focused: false }, 700)
    for (const k of ticks(s)) {
      expect(k.x).toBeGreaterThanOrEqual(s.left)
      expect(k.x).toBeLessThanOrEqual(s.plotEnd)
    }
  })
})

describe('durations', () => {
  test.each([
    [250, '250ms'], [1500, '1.5s'], [61_000, '1m 1s'], [3_660_000, '1h 1m'], [-1, '-'], [Number.NaN, '-'],
  ])('%s -> %s', (value, text) => expect(formatDuration(value)).toBe(text))

  test('run time is start to end, to now while running, null before it starts', () => {
    expect(jobDurationMs(job('a', 'completed', { startedAt: t(-30), completedAt: t(-10) }), NOW)).toBe(20_000)
    expect(jobDurationMs(job('b', 'running', { startedAt: t(-30) }), NOW)).toBe(30_000)
    expect(jobDurationMs(job('c', 'pending'), NOW)).toBeNull()
  })
})

describe('summary text alternative', () => {
  test('reads the chart as a sentence', () => {
    const root = job('r', 'completed', { createdAt: t(-15), completedAt: t(0) })
    const kids = [job('a', 'completed'), job('b', 'failed'), job('c', 'completed')]
    const s = summarize(root, kids, 1, NOW)
    expect(summaryText(s)).toBe('1 root, 3 children, 3 completed, 1 failed, total 15.0s')
  })

  test('singular child, and no total when the root has no creation time', () => {
    const s = summarize({ id: 'r', status: 'pending', fanOutIndex: 0 }, [job('a', 'pending')], 0, NOW)
    expect(summaryText(s)).toBe('1 root, 1 child, 2 pending')
  })

  test('an unknown status is still counted', () => {
    const s = summarize(job('r', 'weird'), [], 0, NOW)
    expect(s.count('weird')).toBe(1)
  })
})

describe('responsive layout', () => {
  test('label gutter clamps on both layouts', () => {
    expect(responsiveLabelWidth(0)).toBe(420)
    expect(responsiveLabelWidth(2000)).toBe(520)
    expect(responsiveLabelWidth(1000)).toBe(420)
    expect(responsiveLabelWidth(360)).toBe(300)
    expect(responsiveLabelWidth(720)).toBe(302.4)
  })

  test('at or below 720px the chart is a list; above it a gantt with a minimum timeline', () => {
    expect(layoutFor(343).compact).toBe(true)
    expect(layoutFor(720).compact).toBe(true)
    expect(layoutFor(721).compact).toBe(false)
    expect(layoutFor(1000).timelineWidth).toBe(MIN_TIMELINE_WIDTH)
    expect(layoutFor(1600).timelineWidth).toBe(1600 - 512)
  })

  test('before the first measurement the chart is not compact', () => {
    expect(layoutFor(0).compact).toBe(false)
  })
})

describe('fanOutStatus: a group says what its children say', () => {
  const kids = (...statuses: string[]) => statuses.map((status) => ({ status }))
  test('running while any child runs, even beside completed ones (the stored status lagged at "pending")', () => {
    expect(fanOutStatus('pending', kids('completed', 'running', 'pending'))).toBe('running')
    expect(fanOutStatus('pending', kids('completed', 'retrying'))).toBe('running')
  })
  test('failed when any child failed (it is what an operator must see), before running', () => {
    expect(fanOutStatus('pending', kids('completed', 'failed', 'running'))).toBe('failed')
  })
  test('completed once every child is; pending when nothing has started', () => {
    expect(fanOutStatus('pending', kids('completed', 'completed'))).toBe('completed')
    expect(fanOutStatus('pending', kids('pending', 'pending'))).toBe('pending')
    expect(fanOutStatus('pending', kids('completed', 'pending'))).toBe('pending')
  })
  test('a stored terminal status wins; no children in the tree keeps the stored status', () => {
    expect(fanOutStatus('completed', kids('running'))).toBe('completed')
    expect(fanOutStatus('failed', kids('completed'))).toBe('failed')
    expect(fanOutStatus('pending', [])).toBe('pending')
  })
  test('buildRows puts the derived status on the group row', () => {
    const rows = buildRows(job('root', 'running'), [{ id: 'f', createdAt: t(-50), status: 'pending' }], [job('c1', 'completed', { fanOutId: 'f', fanOutIndex: 0 }), job('c2', 'running', { fanOutId: 'f', fanOutIndex: 1 })])
    const group = rows.find((r) => r.kind === 'fanout')!
    expect(group.kind === 'fanout' && group.status).toBe('running')
  })
})
