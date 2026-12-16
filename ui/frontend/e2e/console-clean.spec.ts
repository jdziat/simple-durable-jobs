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
  ['jobs attention with range and metadata', '/#/jobs?status=attention&since=24h&meta=team%3Apayments&sort=type%3Aasc'],
  ['jobs bare (triage default)', '/#/jobs'],
  ['jobs all=1', '/#/jobs?all=1'],
  ['jobs malformed query', '/#/jobs?status=nope&page=-3&since=zzz&meta=bad&sort=x:y'],
  ['job detail', `/#/jobs/${JOBS.FAILED_2}`],
  ['running job detail', `/#/jobs/${JOBS.RUNNING_1}`],
  ['queues', '/#/queues'],
  ['scheduled', '/#/scheduled'],
  ['workflows', '/#/workflows'],
  ['workflow detail', `/#/workflows/${JOBS.WORKFLOW_ROOT}`],
  ['job detail of a workflow root (timeline)', `/#/jobs/${JOBS.WORKFLOW_ROOT}`],
  ['job detail of a workflow child (timeline)', `/#/jobs/${JOBS.WORKFLOW_CHILD_1}`],
  ['dead-lettered job detail', `/#/jobs/${JOBS.DEADLETTERED_1}`],
  ['workflow opened from a child id', `/#/workflows/${JOBS.WORKFLOW_CHILD_2}`],
  // I5: the four list routes with their URL state, which is where a bad parse or an unfilterable query would show up.
  ['queues filtered and sorted', '/#/queues?q=emails&sort=failed%3Adesc'],
  ['queues malformed query', '/#/queues?sort=nope%3Aup&q=%00'],
  ['scheduled filtered and sorted', '/#/scheduled?name=clean&health=attention&sort=name%3Adesc'],
  ['scheduled malformed query', '/#/scheduled?health=zzz&sort=what'],
  ['workflows filtered', '/#/workflows?status=failed&sort=newest&q=batch'],
  ['workflows second page', '/#/workflows?page=2'],
  ['workflows malformed query', '/#/workflows?status=nope&page=-4&sort=up'],
]

/** A route's own loading placeholders: skeleton rows and cards, and anything labelled "Loading ...". */
const LOADING = '[aria-label^="Loading"], tr.skeleton-row, .skeleton-card, .sk-cell, .skeleton-block'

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
      // The first stats answer is the other first-load request: wait for it by its visible effect, not for a duration.
      await expect(page.getByTestId('shell-status')).toBeVisible({ timeout: 10_000 })
      expect(problems).toEqual([])
    })
  }

  test('walking every route in one session stays clean', async ({ page }) => {
    const problems = watch(page)
    await page.goto('/#/')
    for (const [name, path] of ROUTES) {
      await page.goto(path)
      await expect(page.getByRole('heading', { level: 1 }), name).toHaveCount(1)
      // The route's resource-ready marker: no loading placeholder left and the status strip answered. (networkidle never
      // fires here: the WatchEvents stream is open for the life of the page.)
      await expect(page.locator(LOADING), name).toHaveCount(0, { timeout: 10_000 })
      await expect(page.getByTestId('shell-status'), name).toBeVisible({ timeout: 10_000 })
    }
    expect(problems).toEqual([])
  })
})
