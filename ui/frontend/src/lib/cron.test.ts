import { describe, expect, test } from 'vitest'
import { cronToProse } from './cron'

describe('cronToProse', () => {
  test('translates common interval patterns', () => {
    expect(cronToProse('*/5 * * * *')).toBe('every 5 minutes')
    expect(cronToProse('0 * * * *')).toBe('every hour')
    expect(cronToProse('15 */2 * * *')).toBe('every 2 hours at minute 15')
  })

  test('translates common daily, weekly, and monthly patterns', () => {
    expect(cronToProse('0 0 * * *')).toBe('every day at midnight')
    expect(cronToProse('30 14 * * 1')).toBe('every Monday at 2:30 PM')
    expect(cronToProse('0 9 15 * *')).toBe('every month on day 15 at 9 AM')
  })

  test('days of the week: weekdays, weekends, lists and ranges', () => {
    expect(cronToProse('0 8 * * 1-5')).toBe('every weekday at 8 AM')
    expect(cronToProse('30 9 * * 0,6')).toBe('every weekend day at 9:30 AM')
    expect(cronToProse('0 7 * * 1,3,5')).toBe('every Monday, Wednesday and Friday at 7 AM')
    expect(cronToProse('0 12 * * 2-4')).toBe('every Tuesday to Thursday at noon')
    expect(cronToProse('0 4 * * 0')).toBe('every Sunday at 4 AM')
    expect(cronToProse('0 4 * * 7')).toBe('every Sunday at 4 AM')
    expect(cronToProse('0 4 * * 0,7')).toBe('every Sunday at 4 AM')
    expect(cronToProse('0 4 * * 7,0')).toBe('every Sunday at 4 AM')
    expect(cronToProse('0 4 * * 0-7')).toBe('every day at 4 AM')
    expect(cronToProse('0 4 * * 0,6,7')).toBe('every weekend day at 4 AM')
    expect(cronToProse('0 4 * * 0,1,7')).toBe('every Sunday and Monday at 4 AM')
  })

  test('a fixed date in a month is said as a date, including one that does not exist', () => {
    expect(cronToProse('0 0 30 2 *')).toBe('every year on 30 February at midnight')
    expect(cronToProse('15 6 1 1 *')).toBe('every year on 1 January at 6:15 AM')
    expect(cronToProse('0 0 1 13 *')).toBe('0 0 1 13 *')
  })

  test('falls back to raw cron for exotic expressions', () => {
    expect(cronToProse('5 4 * */2 1-5')).toBe('5 4 * */2 1-5')
    expect(cronToProse('@daily')).toBe('@daily')
  })
})
