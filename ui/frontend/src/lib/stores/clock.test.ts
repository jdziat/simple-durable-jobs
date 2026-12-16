import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'
import { createClock } from './clock.svelte'

describe('createClock', () => {
  beforeEach(() => { vi.useFakeTimers() })
  afterEach(() => { vi.useRealTimers() })

  test('ticks once per interval while started, and not at all before start or after stop', () => {
    let t = 1000
    const clock = createClock(1000, () => t)
    expect(clock.now).toBe(1000)
    t = 2000
    vi.advanceTimersByTime(5000)
    expect(clock.now).toBe(1000)

    clock.start()
    expect(clock.running).toBe(true)
    expect(clock.now).toBe(2000)
    t = 3000
    vi.advanceTimersByTime(1000)
    expect(clock.now).toBe(3000)

    clock.stop()
    expect(clock.running).toBe(false)
    t = 9000
    vi.advanceTimersByTime(5000)
    expect(clock.now).toBe(3000)
    expect(vi.getTimerCount()).toBe(0)
  })

  test('start is idempotent: one timer, however many times it is asked', () => {
    const clock = createClock(1000, () => 1)
    clock.start()
    clock.start()
    clock.start()
    expect(vi.getTimerCount()).toBe(1)
    clock.stop()
  })

  test('tick reads the clock on demand', () => {
    let t = 5
    const clock = createClock(1000, () => t)
    t = 77
    clock.tick()
    expect(clock.now).toBe(77)
  })
})
