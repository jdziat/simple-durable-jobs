import { expect, test, type Page } from '@playwright/test'
import { icons } from '../src/lib/icons'
import { countRpc, failRpc, noLiveStream, rewriteRpc } from './helpers/rpc'

// I5 Scheduled: a countdown that cannot lie, health in words, filters in the URL, cards at 375.
// Read-only against the seed (one schedule, "cleanup", every 5 minutes on queue "maintenance").

const SCHED = '/#/scheduled'
const rows = (page: Page) => page.locator('.scheduled-table tbody tr')

async function open(page: Page, url = SCHED) {
  await page.goto(url)
  await expect(page.locator('.scheduled-table, .cards .card').first()).toBeVisible({ timeout: 10_000 })
}

/** The seeded schedule plus an overdue one and one that can never fire. */
async function unhealthy(page: Page) {
  await rewriteRpc(page, 'ListScheduledJobs', (m) => {
    const base = m.jobs[0]
    m.jobs = [
      base,
      { ...base, name: 'digest', schedule: '0 * * * *', queue: 'emails', overdue: true, missedFires: '3', expectedLastRun: new Date(Date.now() - 3 * 3600_000).toISOString(), lastRun: new Date(Date.now() - 4 * 3600_000).toISOString() },
      { ...base, name: 'broken', schedule: '0 0 30 2 *', queue: 'maintenance', neverFires: true, nextRun: undefined },
    ]
  })
}

test.describe('Scheduled: the countdown', () => {
  test('counts down, says "due now" at the boundary, then asks once so the new next run lands without waiting for the poll', async ({ page }) => {
    await noLiveStream(page)
    // Time is PAUSED: nothing fires unless the test moves the clock, so the 5s poll cannot be what refreshes the list.
    await page.clock.install({ time: new Date('2026-12-05T12:00:00Z') })
    await page.clock.pauseAt(new Date('2026-12-05T12:00:00.500Z'))
    let calls = 0
    await rewriteRpc(page, 'ListScheduledJobs', (m) => {
      calls++
      // The first answer says the next run is 3s away; every later one says an hour away.
      m.jobs[0].nextRun = new Date(Date.parse('2026-12-05T12:00:00Z') + (calls === 1 ? 3000 : 3_600_000)).toISOString()
    })
    await page.goto(SCHED)
    const next = rows(page).first().locator('td').nth(3)
    await expect(next).toContainText('in 2s', { timeout: 10_000 })
    expect(calls).toBe(1)

    await page.clock.runFor(1000)
    await expect(next).toContainText('in 1s')
    expect(calls).toBe(1)

    // 2.5s on is 12:00:04: the 12:00:03 boundary has passed, and the poll (5s from load) has not fired.
    await page.clock.runFor(2500)
    await expect.poll(() => calls, { timeout: 5000 }).toBe(2)
    await expect(next).toContainText('in 59m', { timeout: 5000 })
    await expect(next).not.toContainText('due now')
    // One boundary, one extra read: not one per tick.
    await page.clock.runFor(2000)
    expect(calls).toBe(2)
  })

  test('a boundary that has passed reads "due now", never "in 0s"', async ({ page }) => {
    await noLiveStream(page)
    await page.clock.install({ time: new Date('2026-12-05T12:00:00Z') })
    await rewriteRpc(page, 'ListScheduledJobs', (m) => {
      m.jobs[0].nextRun = new Date(Date.parse('2026-12-05T12:00:00Z') - 4000).toISOString()
    })
    await page.goto(SCHED)
    await expect(rows(page).first().locator('td').nth(3)).toContainText('due now', { timeout: 10_000 })
    await expect(rows(page).first().locator('td').nth(3)).not.toContainText('in 0s')
  })

  test('the poll stays at 5 seconds even while the live stream is up', async ({ page }) => {
    await page.clock.install({ time: new Date('2026-12-05T12:00:00Z') })
    const reads = countRpc(page, 'ListScheduledJobs')
    await page.goto(SCHED)
    await expect(rows(page).first()).toBeVisible({ timeout: 10_000 })
    await expect(page.getByTestId('live-toggle')).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    const before = reads.count
    await page.clock.runFor(11_000)
    await expect.poll(() => reads.count, { timeout: 5000 }).toBeGreaterThanOrEqual(before + 2)
  })
})

test.describe('Scheduled: health and last run', () => {
  test('on track, overdue (with the miss count) and never fires are three different words and tones', async ({ page }) => {
    await unhealthy(page)
    await open(page)
    await expect(rows(page).locator('.health-badge')).toHaveCount(3)
    const cleanup = rows(page).filter({ hasText: 'cleanup' })
    const digest = rows(page).filter({ hasText: 'digest' })
    const broken = rows(page).filter({ hasText: 'broken' })
    await expect(cleanup.locator('.health-badge')).toContainText('On track')
    await expect(digest.locator('.health-badge')).toContainText('Overdue · 3 missed')
    await expect(broken.locator('.health-badge')).toContainText('Never fires')
    await expect(cleanup.locator('.health-badge')).toHaveAttribute('data-tone', 'neutral')
    await expect(digest.locator('.health-badge')).toHaveAttribute('data-tone', 'warn')
    await expect(broken.locator('.health-badge')).toHaveAttribute('data-tone', 'danger')
  })

  test('why a schedule is unhealthy is in its tooltip and its accessible text', async ({ page }) => {
    await unhealthy(page)
    await open(page)
    const digest = rows(page).filter({ hasText: 'digest' }).locator('.health-badge')
    await expect(digest).toHaveAttribute('title', /Expected .* · 3 missed: the scheduler or worker may not be running/)
    await expect(digest.locator('.visually-hidden')).toContainText('the scheduler or worker may not be running')
    await expect(rows(page).filter({ hasText: 'broken' }).locator('.health-badge')).toHaveAttribute('title', /can never match/)
    await expect(rows(page).filter({ hasText: 'cleanup' }).locator('.health-badge')).not.toHaveAttribute('title', /.*/)
  })

  test('an overdue schedule says what it owes ("due HH:MM (3 missed)"), not a countdown; a healthy one counts down', async ({ page }) => {
    await unhealthy(page)
    await open(page)
    await expect(rows(page).filter({ hasText: 'digest' }).locator('td').nth(3)).toHaveText(/^due \d\d:\d\d \(3 missed\)$/)
    await expect(rows(page).filter({ hasText: 'cleanup' }).locator('td').nth(3)).toContainText('in ')
  })

  test('a never-fires schedule has no next run: a dash, and it sorts last', async ({ page }) => {
    await unhealthy(page)
    await open(page)
    await expect(rows(page).filter({ hasText: 'broken' }).locator('td').nth(3)).toHaveText('—')
    await expect(rows(page).last()).toContainText('broken')
  })

  test('last run is shown when the API has one, with the exact time in its tooltip, and a dash with a reason when it does not', async ({ page }) => {
    await unhealthy(page)
    await open(page)
    const digest = rows(page).filter({ hasText: 'digest' }).locator('td').nth(4)
    await expect(digest).toContainText(/^\d+h\d+m ago$/)
    await expect(digest.locator('.time')).toHaveAttribute('title', /\d\d:\d\d:\d\d/)
    const cleanup = rows(page).filter({ hasText: 'cleanup' }).locator('td').nth(4)
    // I6: a schedule that has not fired says "never run" (a dash reads as missing data), with its reason as a tooltip.
    await expect(cleanup).toHaveText('never run')
    await expect(cleanup.locator('.muted')).toHaveAttribute('title', 'This schedule has not fired yet')
  })

  test('the health filter shows what needs attention and is the URL', async ({ page }) => {
    await unhealthy(page)
    await open(page)
    await page.getByRole('combobox', { name: 'Filter scheduled jobs by health' }).selectOption('attention')
    await expect(page).toHaveURL(/#\/scheduled\?health=attention$/)
    await expect(rows(page)).toHaveCount(2)
    await expect(rows(page).filter({ hasText: 'cleanup' })).toHaveCount(0)
    await expect(page.locator('.summary')).toContainText('2 of 3 scheduled jobs')
    await page.reload()
    await expect(page.getByRole('combobox', { name: 'Filter scheduled jobs by health' })).toHaveValue('attention')
    await expect(rows(page)).toHaveCount(2)
  })
})

test.describe('Scheduled: filters and sort', () => {
  test('name, queue and sort are all in the URL and survive a reload', async ({ page }) => {
    await unhealthy(page)
    await open(page, '/#/scheduled?queue=maint&sort=name%3Adesc')
    await expect(page.locator('.filters input[name="queue"]')).toHaveValue('maint')
    await expect(rows(page)).toHaveCount(2)
    await expect(rows(page).first()).toContainText('cleanup')
    await expect(page.locator('.scheduled-table thead th', { hasText: 'Name' })).toHaveAttribute('aria-sort', 'descending')
    await page.locator('.filters input[name="name"]').fill('brok')
    await expect(page).toHaveURL(/#\/scheduled\?name=brok&queue=maint&sort=name%3Adesc$/)
    await expect(rows(page)).toHaveCount(1)
  })

  test('only the sorted column says so, and a header click flips it', async ({ page }) => {
    await open(page)
    await expect(page.locator('.scheduled-table thead th', { hasText: 'Next run' })).toHaveAttribute('aria-sort', 'ascending')
    await expect(page.locator('.scheduled-table thead th', { hasText: 'Name' })).toHaveAttribute('aria-sort', 'none')
    await page.locator('.scheduled-table thead th', { hasText: 'Next run' }).getByRole('button').click()
    await expect(page.locator('.scheduled-table thead th', { hasText: 'Next run' })).toHaveAttribute('aria-sort', 'descending')
    await expect(page).toHaveURL(/#\/scheduled\?sort=nextRun%3Adesc$/)
  })

  test('every filter has an accessible name; the empty result offers Clear filters', async ({ page }) => {
    await open(page)
    await expect(page.getByRole('searchbox', { name: 'Filter scheduled jobs by name' })).toBeVisible()
    await expect(page.getByRole('searchbox', { name: 'Filter scheduled jobs by queue' })).toBeVisible()
    await expect(page.getByRole('combobox', { name: 'Filter scheduled jobs by health' })).toBeVisible()
    await page.locator('.filters input[name="name"]').fill('zzz')
    await expect(page.locator('.empty')).toContainText('No scheduled jobs match')
    await page.getByRole('button', { name: 'Clear filters' }).click()
    await expect(page).toHaveURL(/#\/scheduled$/)
    await expect(rows(page)).toHaveCount(1)
  })
})

test.describe('Scheduled: states', () => {
  test('no schedules: a plain empty state that says how to create one, with a docs link and no fake button', async ({ page }) => {
    await rewriteRpc(page, 'ListScheduledJobs', (m) => { m.jobs = [] })
    await page.goto(SCHED)
    const empty = page.locator('.empty')
    await expect(empty).toContainText('No scheduled jobs')
    await expect(empty.getByText('queue.Schedule()')).toBeVisible()
    const docs = empty.getByRole('link', { name: 'Scheduling docs' })
    await expect(docs).toHaveAttribute('href', 'https://jdziat.github.io/simple-durable-jobs/docs/api-reference/scheduling/')
    await expect(docs).toHaveAttribute('rel', /noopener/)
    await expect(empty.getByRole('button')).toHaveCount(0)
    await expect(page.locator('.summary')).toHaveCount(0)
    // No filters over nothing, and the icon is the scheduled calendar, not a magnifier.
    await expect(page.locator('.filters')).toHaveCount(0)
    await expect(empty.locator('svg path')).toHaveAttribute('d', icons.calendar)
  })

  test('first load fails: one plain page with Reload', async ({ page }) => {
    const failing = await failRpc(page, 'ListScheduledJobs', 500, 'internal', 'boom')
    await page.goto(SCHED)
    const state = page.locator('.page-state[data-kind="failed"]')
    await expect(state).toBeVisible({ timeout: 10_000 })
    await expect(state).toContainText('The server hit an error.')
    await expect(page).toHaveTitle("Couldn't load schedules · Durable Jobs")
    failing.stop()
    await state.getByRole('button', { name: 'Reload', exact: true }).click()
    await expect(rows(page).first()).toBeVisible()
  })

  test('a later failure keeps the schedules and shows the stale strip', async ({ page }) => {
    await noLiveStream(page)
    await open(page)
    const failing = await failRpc(page, 'ListScheduledJobs', 500, 'unavailable', 'blip')
    const stale = page.getByTestId('scheduled-stale')
    await expect(stale).toBeVisible({ timeout: 9000 })
    await expect(rows(page)).toHaveCount(1)
    await expect(page.locator('.toast-err')).toHaveCount(0)
    failing.stop()
    await stale.getByRole('button', { name: 'Reload', exact: true }).click()
    await expect(stale).toHaveCount(0)
  })

  test('frozen: the notice shows and the list is not re-read', async ({ page }) => {
    await open(page)
    await expect(page.getByTestId('live-toggle')).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    await page.getByTestId('live-toggle').click()
    await expect(page.getByTestId('frozen-notice')).toBeVisible()
    const reads = countRpc(page, 'ListScheduledJobs')
    // A negative: the Scheduled list polls every 5s, so 6.5s is one full poll interval and then some: a frozen list must
    // still not ask. A duration is the only thing to wait for.
    await page.waitForTimeout(6500)
    expect(reads.count).toBe(0)
  })
})

test.describe('Scheduled at 375', () => {
  test.use({ viewport: { width: 375, height: 812 } })

  test('cards, no sideways scroll, 44px filters, a named sort Select', async ({ page }) => {
    await unhealthy(page)
    await open(page)
    await expect(page.locator('.cards .card')).toHaveCount(3)
    await expect(page.locator('.scheduled-table')).toHaveCount(0)
    expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)).toBeLessThanOrEqual(0)
    for (const el of await page.locator('.filters input, .filters select').all()) expect((await el.boundingBox())!.height).toBeGreaterThanOrEqual(44)
    await page.getByRole('combobox', { name: 'Sort scheduled jobs' }).selectOption('name:asc')
    await expect(page).toHaveURL(/#\/scheduled\?sort=name%3Aasc$/)
    await expect(page.locator('.cards .card').first()).toContainText('broken')
  })

  test('the sort Select can show ANY applied sort: a header-chosen "Name, descending" is selected and named', async ({ page }) => {
    await open(page, '/#/scheduled?sort=name%3Adesc')
    const sort = page.getByRole('combobox', { name: 'Sort scheduled jobs' })
    await expect(sort).toHaveValue('name:desc')
    await expect(sort.locator('option:checked')).toHaveText('Name, descending')
  })

  test('a card says name, health, cron in words, queue, next and last run', async ({ page }) => {
    await unhealthy(page)
    await open(page)
    const card = page.locator('.cards .card', { hasText: 'digest' })
    await expect(card.locator('.health-badge')).toContainText('Overdue · 3 missed')
    await expect(card.locator('.cron-cell code')).toHaveText('0 * * * *')
    await expect(card.locator('dt')).toHaveText(['Queue', 'Next run', 'Last run'])
    await expect(card.locator('dd').first()).toHaveText('emails')
  })
})
