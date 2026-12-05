// A shared "now" that ticks, for views that draw time passing (a running bar, "Running for 5m38s").
// One reading drives every figure in a view, so two numbers on one card can never disagree by a
// second. The owner starts it on mount and stops it on destroy; nothing runs while no one watches.

export function createClock(intervalMs = 1000, read: () => number = Date.now) {
  let now = $state(read())
  let timer: ReturnType<typeof setInterval> | null = null
  return {
    get now() {
      return now
    },
    /** Read the clock now (e.g. when the data it describes changed). */
    tick() {
      now = read()
    },
    start() {
      if (timer !== null) return
      now = read()
      timer = setInterval(() => {
        now = read()
      }, intervalMs)
    },
    stop() {
      if (timer !== null) clearInterval(timer)
      timer = null
    },
    get running() {
      return timer !== null
    },
  }
}
