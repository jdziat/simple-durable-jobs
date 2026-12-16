function plural(value: number, unit: string): string {
  return `${value} ${unit}${value === 1 ? '' : 's'}`
}

function hourLabel(hour: number, minute: number): string {
  if (hour === 0 && minute === 0) return 'midnight'
  if (hour === 12 && minute === 0) return 'noon'
  const suffix = hour >= 12 ? 'PM' : 'AM'
  const h = hour % 12 || 12
  return minute === 0 ? `${h} ${suffix}` : `${h}:${String(minute).padStart(2, '0')} ${suffix}`
}

const DAY_NAMES = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday']
const MONTH_NAMES = ['', 'January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December']

/** "weekday", "Monday", "Monday to Friday", "Monday, Wednesday and Friday"; null when the field is not a plain list of days. */
function daysOfWeek(field: string): string | null {
  if (field === '1-5') return 'weekday'
  if (field === '0-7') return 'day'
  const days: number[] = []
  const seen = new Set<number>()
  const parts = field.split(',')
  for (const part of parts) {
    const range = part.match(/^([0-7])-([0-7])$/)
    if (range) {
      if (parts.length > 1 || Number(range[1]) >= Number(range[2])) return null
      return `${DAY_NAMES[Number(range[1])]} to ${DAY_NAMES[Number(range[2])]}`
    }
    if (!/^[0-7]$/.test(part)) return null
    const day = Number(part) % 7
    if (!seen.has(day)) {
      seen.add(day)
      days.push(day)
    }
  }
  if (days.length === 2 && seen.has(0) && seen.has(6)) return 'weekend day'
  const names = days.map((d) => DAY_NAMES[d])
  return names.length === 1 ? names[0] : `${names.slice(0, -1).join(', ')} and ${names[names.length - 1]}`
}

export function cronToProse(expr: string): string {
  const raw = expr.trim()
  const parts = raw.split(/\s+/)
  if (parts.length !== 5) return raw

  const [minute, hour, dom, month, dow] = parts
  if (month !== '*') {
    // A fixed date in a fixed month ("0 0 30 2 *"): said as a date, even when the date does not exist (that is
    // the point of showing it: the schedule is flagged "never fires" beside it).
    if (/^\d+$/.test(minute) && /^\d+$/.test(hour) && /^\d+$/.test(dom) && /^([1-9]|1[0-2])$/.test(month) && dow === '*' && Number(minute) <= 59 && Number(hour) <= 23) {
      return `every year on ${Number(dom)} ${MONTH_NAMES[Number(month)]} at ${hourLabel(Number(hour), Number(minute))}`
    }
    return raw
  }

  const everyMinute = minute.match(/^\*\/(\d+)$/)
  if (everyMinute && hour === '*' && dom === '*' && dow === '*') {
    return `every ${plural(Number(everyMinute[1]), 'minute')}`
  }

  const everyHour = hour.match(/^\*\/(\d+)$/)
  if (/^\d+$/.test(minute) && everyHour && dom === '*' && dow === '*') {
    const n = Number(everyHour[1])
    return Number(minute) === 0 ? `every ${plural(n, 'hour')}` : `every ${plural(n, 'hour')} at minute ${Number(minute)}`
  }

  if (minute === '0' && hour === '*' && dom === '*' && dow === '*') return 'every hour'

  if (/^\d+$/.test(minute) && /^\d+$/.test(hour)) {
    const m = Number(minute)
    const h = Number(hour)
    if (m > 59 || h > 23) return raw
    if (dom === '*' && dow === '*') return `every day at ${hourLabel(h, m)}`
    if (dom === '*' && dow !== '*') {
      const days = daysOfWeek(dow)
      if (days !== null) return `every ${days} at ${hourLabel(h, m)}`
    }
    if (/^\d+$/.test(dom) && dow === '*') return `every month on day ${Number(dom)} at ${hourLabel(h, m)}`
  }

  return raw
}
