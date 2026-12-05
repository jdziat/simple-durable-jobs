// One definition of "how old is too old" for a pending job. The shell strip,
// the Dashboard tile, the Queues table and the Jobs age column all read it, so
// the same fact never shows two severities.

/** Age at which a pending job becomes amber. */
export const AGE_WARN_AFTER_SEC = 120
/** Age at which a pending job becomes red. */
export const AGE_DANGER_AFTER_SEC = 600

export type AgeHeatLevel = 'neutral' | 'warn' | 'danger'

export function ageHeatLevel(
  ageSec: number,
  warnAfterSec = AGE_WARN_AFTER_SEC,
  dangerAfterSec = AGE_DANGER_AFTER_SEC,
): AgeHeatLevel {
  if (ageSec >= dangerAfterSec) return 'danger'
  if (ageSec >= warnAfterSec) return 'warn'
  return 'neutral'
}
