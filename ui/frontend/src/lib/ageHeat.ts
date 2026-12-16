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

// Per-status age rules, in one place. A pending job is waiting on someone, so it heats early.
// A running job is healthy until it has run for a long time: amber at 30 minutes (may be stuck),
// red only at 6 hours. Nothing else is coloured: a finished job's age is a fact, not an alarm.

/** A running job turns amber after this long. */
export const RUNNING_WARN_AFTER_SEC = 30 * 60
/** A running job turns red after this long (a stuck handler, not a slow one). */
export const RUNNING_DANGER_AFTER_SEC = 6 * 60 * 60

export interface AgeRule {
  heat: boolean
  warn?: number
  danger?: number
  /** One sentence for the Age cell's tooltip and the info popover; '' when the age is not coloured. */
  note: string
}

export function ageRuleFor(status: string): AgeRule {
  if (status === 'running') {
    return {
      heat: true,
      warn: RUNNING_WARN_AFTER_SEC,
      danger: RUNNING_DANGER_AFTER_SEC,
      note: 'Running for over 30 minutes: may be stuck (amber); over 6 hours is red.',
    }
  }
  if (status === 'pending') {
    return { heat: true, note: 'Pending for over 2 minutes is amber; over 10 minutes is red.' }
  }
  return { heat: false, note: '' }
}

/** The colour level of a job of `status` that has been waiting or running for `ageSec`. */
export function ageLevelFor(status: string, ageSec: number): AgeHeatLevel {
  const rule = ageRuleFor(status)
  if (!rule.heat) return 'neutral'
  return ageHeatLevel(ageSec, rule.warn, rule.danger)
}
