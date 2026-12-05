import { describe, expect, test } from 'vitest'
import { progressPct, progressWords, progressWordsWithRoot, rootFailedNote, segmentPct, segmentsOf } from './workflowProgress'

describe('segmentsOf', () => {
  test('the four segments add up to the total', () => {
    const s = segmentsOf({ total: 10, completed: 3, failed: 1, running: 2 })
    expect(s).toMatchObject({ completed: 3, failed: 1, runningBar: 2, other: 4, clamped: false })
    expect(s.completed + s.failed + s.runningBar + s.other).toBe(10)
  })

  test('a roll-up that reports more than the total is clamped in order (done, failed, running) and flagged', () => {
    const s = segmentsOf({ total: 5, completed: 4, failed: 3, running: 2 })
    expect(s).toMatchObject({ completed: 4, failed: 1, runningBar: 0, other: 0, clamped: true })
    expect(s.completed + s.failed + s.runningBar + s.other).toBe(5)
  })

  test('the reported running count survives the clamp, so the words never hide it', () => {
    expect(segmentsOf({ total: 2, completed: 2, failed: 0, running: 3 }).running).toBe(3)
  })

  test('negative and empty inputs give an empty track, not NaN', () => {
    const s = segmentsOf({ total: -1, completed: -2, failed: -3, running: -4 })
    expect(s).toMatchObject({ total: 0, completed: 0, failed: 0, runningBar: 0, other: 0, running: 0 })
    expect(segmentPct(0, 0)).toBe(0)
    expect(progressPct(s)).toBe(0)
  })
})

describe('percentages and words', () => {
  test('segment share is bounded 0..100', () => {
    expect(segmentPct(5, 10)).toBe(50)
    expect(segmentPct(20, 10)).toBe(100)
    expect(segmentPct(-1, 10)).toBe(0)
  })

  test('progress never passes aria-valuemax', () => {
    expect(progressPct({ completed: 12, total: 10 })).toBe(100)
    expect(progressPct({ completed: 1, total: 3 })).toBe(33)
  })

  test('the words claim only what the roll-up knows: in progress (not "running"), other (not "not started")', () => {
    const words = progressWords(segmentsOf({ total: 3, completed: 1, failed: 0, running: 1 }))
    expect(words).toBe('1/3 completed, 1 in progress, 1 other')
    expect(words).not.toMatch(/running|not started|pending/)
  })

  test('words name every non-empty segment', () => {
    expect(progressWords(segmentsOf({ total: 10, completed: 3, failed: 1, running: 2 }))).toBe('3/10 completed, 1 failed, 2 in progress, 4 other')
    expect(progressWords(segmentsOf({ total: 4, completed: 4, failed: 0, running: 0 }))).toBe('4/4 completed')
  })
})

describe('a failed root is never drawn as a success', () => {
  const done = segmentsOf({ total: 2, completed: 2, failed: 0, running: 0 })

  test('a root that failed after every child completed says exactly that', () => {
    expect(rootFailedNote('failed', done)).toBe('Root failed after children completed')
    expect(progressWordsWithRoot(done, 'failed')).toBe('2/2 completed, root failed after children completed')
  })

  test('a failed root with failed or unfinished children is plainly "Root job failed"', () => {
    expect(rootFailedNote('failed', segmentsOf({ total: 4, completed: 2, failed: 1, running: 1 }))).toBe('Root job failed')
    expect(rootFailedNote('failed', segmentsOf({ total: 4, completed: 2, failed: 0, running: 2 }))).toBe('Root job failed')
    expect(rootFailedNote('failed', segmentsOf({ total: 0, completed: 0, failed: 0, running: 0 }))).toBe('Root job failed')
  })

  test('any other root status adds nothing, and the old words are unchanged', () => {
    for (const status of ['running', 'completed', 'cancelled', 'pending', '']) expect(rootFailedNote(status, done)).toBe('')
    expect(progressWordsWithRoot(done, 'completed')).toBe(progressWords(done))
  })
})
