<script module lang="ts">
  export { ageHeatLevel } from '../ageHeat'
</script>

<script lang="ts">
  import { relative } from '../time'
  import { AGE_DANGER_AFTER_SEC, AGE_WARN_AFTER_SEC, ageHeatLevel } from '../ageHeat'

  type ProtoTimestamp = { toDate?: () => Date; seconds?: bigint | number | string; nanos?: number }
  type TimeInput = number | Date | ProtoTimestamp | null | undefined

  let {
    ts,
    warnAfterSec = AGE_WARN_AFTER_SEC,
    dangerAfterSec = AGE_DANGER_AFTER_SEC,
    heat = true,
  }: {
    ts: TimeInput
    warnAfterSec?: number
    dangerAfterSec?: number
    /** False for a finished job: its age is a fact, not an alarm, so it stays neutral. */
    heat?: boolean
  } = $props()

  function epoch(value: TimeInput): number {
    if (!value) return Date.now()
    if (value instanceof Date) return value.getTime()
    if (typeof value === 'number') return value
    if (typeof value.toDate === 'function') return value.toDate().getTime()
    return Number(value.seconds ?? 0) * 1000 + Math.floor(Number(value.nanos ?? 0) / 1_000_000)
  }

  let ageSec = $derived(Math.max(0, Math.floor((Date.now() - epoch(ts)) / 1000)))
  let level = $derived(heat ? ageHeatLevel(ageSec, warnAfterSec, dangerAfterSec) : 'neutral')
</script>

<span class="age-heat level-{level}">{relative(ts)}</span>

<style>
  .age-heat {
    font-family: var(--font-mono);
    font-size: var(--fs-label);
    font-feature-settings: var(--num);
    white-space: nowrap;
  }

  .level-neutral {
    color: var(--fg-secondary);
  }

  .level-warn {
    color: var(--sig-warn);
  }

  .level-danger {
    color: var(--sig-danger);
  }
</style>
