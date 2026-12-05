import { test, expect, type Page } from '@playwright/test'
import { JOBS } from './helpers/seed-data'

// The overhaul audit saw "3 HTTP 400s per page load, unexplained". This guard is
// deliberately allow-list-free: every route must load with no console error or
// warning, no uncaught page error, and no 4xx/5xx response. If a real failure
// ever lands here, fix its source; do not add an exception.

const ROUTES: [string, string][] = [
  ['dashboard', '/#/'],
  ['jobs', '/#/jobs'],
  ['jobs filtered', '/#/jobs?status=failed'],
  ['job detail', `/#/jobs/${JOBS.FAILED_2}`],
  ['running job detail', `/#/jobs/${JOBS.RUNNING_1}`],
  ['queues', '/#/queues'],
  ['scheduled', '/#/scheduled'],
  ['workflows', '/#/workflows'],
  ['workflow detail', `/#/workflows/${JOBS.WORKFLOW_ROOT}`],
]

function watch(page: Page) {
  const problems: string[] = []
  page.on('console', (m) => {
    if (m.type() === 'error' || m.type() === 'warning') problems.push(`console.${m.type()}: ${m.text()}`)
  })
  page.on('pageerror', (e) => problems.push(`pageerror: ${e.message}`))
  page.on('response', (r) => {
    if (r.status() >= 400) problems.push(`HTTP ${r.status()} ${r.request().method()} ${r.url()}`)
  })
  return problems
}

test.describe('Console and network stay clean', () => {
  for (const [name, path] of ROUTES) {
    test(`${name}: no console errors and no 4xx/5xx`, async ({ page }) => {
      const problems = watch(page)
      await page.goto(path)
      await expect(page.getByRole('heading', { level: 1 })).toHaveCount(1)
      // Long enough for the first poll and the live stream's grace to pass.
      await expect(page.getByTestId('live-toggle')).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
      await page.waitForTimeout(500)
      expect(problems).toEqual([])
    })
  }

  test('walking every route in one session stays clean', async ({ page }) => {
    const problems = watch(page)
    await page.goto('/#/')
    for (const [, path] of ROUTES) {
      await page.goto(path.replace('/#', '/#'))
      await page.waitForTimeout(250)
    }
    expect(problems).toEqual([])
  })
})
