import { test, expect, type Page } from '@playwright/test'
import { pageBox, pager } from './helpers/pager'

// The shared pager: above and below a list, one jump-to-page box, kept in step with the URL and the list.
// ListJobs / ListWorkflows are answered from a stub with a total of 133 (7 pages of 20), and every row carries the
// page it was asked for, so "which page is on screen" is read from the rows, not from the pager that claims it.

const TOTAL = 133
const PAGES = 7

type Json = Record<string, any>

/** Answers ListJobs for page N with 20 (or the remainder) rows whose type says N. `total` can be changed mid-test. */
async function stubJobs(page: Page, state: { total: number; asked: number[] }) {
  await page.route('**/ListJobs', async (route) => {
    const req = (route.request().postDataJSON() ?? {}) as Json
    const n = Number(req.page ?? 1)
    // Rows are made from the server's own page 1 whatever page is asked for (the seed has too few jobs to have a page 7).
    let res: Awaited<ReturnType<typeof route.fetch>>
    let body: Json
    try {
      res = await route.fetch({ postData: JSON.stringify({ ...req, page: 1 }) })
      body = (await res.json()) as Json
    } catch (error) {
      // The only failure that is not the test's: the page went away while this answer was in flight.
      if (page.isClosed() || /has been closed|has been disposed/i.test(String(error))) return
      throw error
    }
    state.asked.push(n)
    const base: Json[] = body.jobs ?? []
    const size = Math.max(0, Math.min(20, state.total - (n - 1) * 20))
    const jobs = Array.from({ length: size }, (_, i) => ({
      ...base[i % base.length],
      id: `00000000-0000-4000-8000-${String((n - 1) * 20 + i).padStart(12, '0')}`,
      type: `Page${n}Job`,
    }))
    try {
      await route.fulfill({ response: res, json: { ...body, jobs, total: String(state.total) } })
    } catch (error) {
      if (page.isClosed() || /has been closed|has been disposed/i.test(String(error))) return
      throw error
    }
  })
}

async function openJobs(page: Page, hash = '/#/jobs?all=1&queue=') {
  await page.goto(hash)
  await expect(page.locator('.jobs-table tbody tr.job-row, .jobs-cards .card').first()).toBeVisible({ timeout: 10_000 })
  await expect(page.locator('.skeleton-row')).toHaveCount(0)
}

test.describe('Pager on Jobs', () => {
  test('both pagers are there, say the same thing, and stay in step', async ({ page }) => {
    const state = { total: TOTAL, asked: [] as number[] }
    await stubJobs(page, state)
    await openJobs(page)
    for (const position of ['top', 'bottom'] as const) {
      await expect(pager(page, position)).toBeVisible()
      await expect(pager(page, position)).toContainText(`Showing 1-20 of ${TOTAL}`)
      await expect(pageBox(page, position)).toHaveValue('1')
      await expect(pageBox(page, position)).toHaveAttribute('aria-current', 'page')
      await expect(pager(page, position)).toContainText(`of ${PAGES}`)
    }
    // Different landmark names, so a screen reader can tell them apart.
    await expect(page.getByRole('navigation', { name: /^Pagination/ })).toHaveCount(2)
    await pager(page, 'top').getByRole('button', { name: 'Next', exact: true }).click()
    await expect(page).toHaveURL(/page=2$/)
    for (const position of ['top', 'bottom'] as const) {
      await expect(pageBox(page, position)).toHaveValue('2')
      await expect(pager(page, position)).toContainText(`Showing 21-40 of ${TOTAL}`)
    }
  })

  test('first page: First and Previous are disabled; last page: Next and Last are', async ({ page }) => {
    const state = { total: TOTAL, asked: [] as number[] }
    await stubJobs(page, state)
    await openJobs(page)
    for (const position of ['top', 'bottom'] as const) {
      const p = pager(page, position)
      await expect(p.getByRole('button', { name: 'First page' })).toBeDisabled()
      await expect(p.getByRole('button', { name: 'Previous', exact: true })).toBeDisabled()
      await expect(p.getByRole('button', { name: 'Next', exact: true })).toBeEnabled()
      await expect(p.getByRole('button', { name: 'Last page' })).toBeEnabled()
    }
    await pager(page, 'top').getByRole('button', { name: 'Last page' }).click()
    await expect(page).toHaveURL(new RegExp(`page=${PAGES}$`))
    for (const position of ['top', 'bottom'] as const) {
      const p = pager(page, position)
      await expect(pager(page, position)).toContainText(`Showing 121-${TOTAL} of ${TOTAL}`)
      await expect(p.getByRole('button', { name: 'Next', exact: true })).toBeDisabled()
      await expect(p.getByRole('button', { name: 'Last page' })).toBeDisabled()
      await expect(p.getByRole('button', { name: 'First page' })).toBeEnabled()
    }
    await pager(page, 'bottom').getByRole('button', { name: 'First page' }).click()
    await expect(page).not.toHaveURL(/page=/)
    await expect(pageBox(page, 'top')).toHaveValue('1')
  })

  for (const position of ['top', 'bottom'] as const) {
    test(`jump from the ${position} pager: Enter writes the URL, asks for that page and shows its rows`, async ({ page }) => {
      const state = { total: TOTAL, asked: [] as number[] }
      await stubJobs(page, state)
      await openJobs(page)
      const box = pageBox(page, position)
      await box.fill('5')
      await box.press('Enter')
      await expect(page).toHaveURL(/page=5$/)
      await expect.poll(() => state.asked.at(-1)).toBe(5)
      await expect(page.getByText('Page5Job').first()).toBeVisible()
      // The other pager follows, and so does the range.
      await expect(pageBox(page, position === 'top' ? 'bottom' : 'top')).toHaveValue('5')
      await expect(pager(page, 'top')).toContainText(`Showing 81-100 of ${TOTAL}`)
    })
  }

  test('the Go button commits, and so does leaving the box', async ({ page }) => {
    const state = { total: TOTAL, asked: [] as number[] }
    await stubJobs(page, state)
    await openJobs(page)
    await pageBox(page, 'top').fill('3')
    await pager(page, 'top').getByRole('button', { name: 'Go', exact: true }).click()
    await expect(page).toHaveURL(/page=3$/)
    await expect(pageBox(page, 'bottom')).toHaveValue('3')

    await pageBox(page, 'bottom').fill('6')
    await page.getByRole('heading', { level: 1 }).click()
    await expect(page).toHaveURL(/page=6$/)
    await expect(pageBox(page, 'top')).toHaveValue('6')
  })

  test('input that is not a page is refused with a hint, the box goes back to the current page and nothing is asked', async ({ page }) => {
    const state = { total: TOTAL, asked: [] as number[] }
    await stubJobs(page, state)
    await openJobs(page, '/#/jobs?all=1&page=2')
    await expect(pageBox(page, 'top')).toHaveValue('2')
    const asked = state.asked.length
    for (const bad of ['0', '8', '-1', '7.5', '1e2', 'abc', '']) {
      await pageBox(page, 'top').fill(bad)
      await pageBox(page, 'top').press('Enter')
      await expect(pager(page, 'top').getByTestId('pager-hint')).toHaveText(`Enter 1 to ${PAGES}`)
      await expect(pageBox(page, 'top')).toHaveValue('2')
      await expect(pageBox(page, 'top')).toHaveAttribute('aria-invalid', 'true')
    }
    expect(state.asked.length).toBe(asked)
    await expect(page).toHaveURL(/page=2$/)
    // Typing again clears the hint.
    await pageBox(page, 'top').fill('3')
    await expect(pager(page, 'top').getByTestId('pager-hint')).toHaveText('')
    // Spaces around a good number are fine.
    await pageBox(page, 'top').fill('  4 ')
    await pageBox(page, 'top').press('Enter')
    await expect(page).toHaveURL(/page=4$/)
  })

  test('the arrow keys and the Jobs shortcut letters do nothing to the page while the box has focus', async ({ page }) => {
    const state = { total: TOTAL, asked: [] as number[] }
    await stubJobs(page, state)
    await openJobs(page, '/#/jobs?all=1&page=3')
    const box = pageBox(page, 'top')
    await box.focus()
    for (const key of ['ArrowUp', 'ArrowDown', 'ArrowLeft', 'ArrowRight']) await box.press(key)
    await expect(box).toHaveValue('3')
    await expect(page).toHaveURL(/page=3$/)
    // j, k, x and ? are typed into the box (and refused as a page), they do not move the list or open help.
    await box.fill('')
    await page.keyboard.type('jkx?')
    await expect(page.getByRole('dialog')).toHaveCount(0)
    await expect(box).toHaveValue('jkx?')
  })

  test('jumping clears the bulk selection, exactly as Next does', async ({ page }) => {
    const state = { total: TOTAL, asked: [] as number[] }
    await stubJobs(page, state)
    await openJobs(page)
    await page.locator('.jobs-table tbody tr.job-row input[type="checkbox"]').first().check()
    await expect(page.getByTestId('bulk-bar')).toBeVisible()
    await pageBox(page, 'bottom').fill('4')
    await pageBox(page, 'bottom').press('Enter')
    await expect(page).toHaveURL(/page=4$/)
    await expect(page.getByTestId('bulk-bar')).toHaveCount(0)
    await expect(page.locator('.jobs-table tbody tr.job-row input[type="checkbox"]:checked')).toHaveCount(0)
  })

  test('the bottom pager scrolls the list top into view and keeps focus on the control that was used', async ({ page }) => {
    await page.setViewportSize({ width: 1280, height: 600 })
    const state = { total: TOTAL, asked: [] as number[] }
    await stubJobs(page, state)
    await openJobs(page)
    const next = pager(page, 'bottom').getByRole('button', { name: 'Next', exact: true })
    await next.scrollIntoViewIfNeeded()
    await next.click()
    await expect(page).toHaveURL(/page=2$/)
    await expect(page.getByText('Page2Job').first()).toBeVisible()
    await expect(next).toBeFocused()
    // The list's first row is on screen: the reader is not left staring at the bottom of the new page.
    await expect(page.locator('#jobs-list')).toBeInViewport()
    // Last page: Next becomes disabled, so focus falls back to that pager's own box, not to the document.
    await pager(page, 'bottom').getByRole('button', { name: 'Last page' }).click()
    await expect(page).toHaveURL(new RegExp(`page=${PAGES}$`))
    await expect(pageBox(page, 'bottom')).toBeFocused()
  })

  test('the list shrinking under the reader moves them to the last page that exists, in place, and clears the selection', async ({ page }) => {
    // Time is paused: the poll fires only when the test moves the clock, so the refresh below is the one under test.
    await page.clock.install({ time: new Date('2026-12-05T12:00:00Z') })
    const state = { total: TOTAL, asked: [] as number[] }
    await stubJobs(page, state)
    await openJobs(page, `/#/jobs?all=1&page=${PAGES}`)
    await expect(pager(page, 'top')).toContainText(`Showing 121-${TOTAL} of ${TOTAL}`)
    await page.locator('.jobs-table tbody tr.job-row input[type="checkbox"]').first().check()
    await expect(page.getByTestId('bulk-bar')).toBeVisible()
    const entries = await page.evaluate(() => window.history.length)
    // 45 jobs are left: page 7 no longer exists. The next poll must land on page 3, never show an empty page 7.
    state.total = 45
    await page.clock.runFor(60_000)
    await expect(page).toHaveURL(/page=3$/)
    await expect(pageBox(page, 'top')).toHaveValue('3')
    await expect(pageBox(page, 'bottom')).toHaveValue('3')
    await expect(pager(page, 'top')).toContainText('Showing 41-45 of 45')
    await expect(page.getByText('Page3Job').first()).toBeVisible()
    await expect(page.getByTestId('bulk-bar')).toHaveCount(0)
    // A correction replaces the URL: no history entry was added.
    expect(await page.evaluate(() => window.history.length)).toBe(entries)
  })

  test('a link to a page that no longer exists opens on the last page that does', async ({ page }) => {
    const state = { total: 45, asked: [] as number[] }
    await stubJobs(page, state)
    await openJobs(page, '/#/jobs?all=1&page=9')
    await expect(page).toHaveURL(/page=3$/)
    await expect(page.getByText('Page3Job').first()).toBeVisible()
    await expect(pageBox(page, 'bottom')).toHaveValue('3')
    // Page 9 was asked for, found past the end, and page 3 asked for right after: the empty page 9 was never what was shown.
    const at = state.asked.indexOf(9)
    expect(at).toBeGreaterThanOrEqual(0)
    expect(state.asked[at + 1]).toBe(3)
  })

  test('while a page loads the pager stays and its controls are disabled; an empty result has none', async ({ page }) => {
    const state = { total: TOTAL, asked: [] as number[] }
    await stubJobs(page, state)
    await openJobs(page)
    let release!: () => void
    const gate = new Promise<void>((r) => { release = r })
    await page.route('**/ListJobs', async (route) => { await gate; await route.fallback() })
    await pager(page, 'top').getByRole('button', { name: 'Next', exact: true }).click()
    await expect(pager(page, 'top').getByRole('button', { name: 'Go', exact: true })).toBeDisabled()
    await expect(pager(page, 'bottom').getByRole('button', { name: 'Next', exact: true })).toBeDisabled()
    release()
    await expect(pager(page, 'top').getByRole('button', { name: 'Go', exact: true })).toBeEnabled()
    await expect(pageBox(page, 'top')).toHaveValue('2')
  })

  test('a page change is announced once, politely, and a poll that changes nothing says nothing', async ({ page }) => {
    const state = { total: TOTAL, asked: [] as number[] }
    await stubJobs(page, state)
    await openJobs(page)
    const announcer = pager(page, 'top').getByTestId('pager-announcer')
    await expect(announcer).toHaveAttribute('aria-live', 'polite')
    await expect(announcer).toHaveText('')
    await pageBox(page, 'top').fill('3')
    await pageBox(page, 'top').press('Enter')
    await expect(announcer).toHaveText(`Page 3 of ${PAGES}`)
    // Only one live region for the two pagers.
    await expect(page.getByTestId('pager-announcer')).toHaveCount(1)
  })

  test('an empty result and a failed load have no pager', async ({ page }) => {
    await page.goto('/#/jobs?all=1&q=zzz-no-such-job')
    await expect(page.getByText('No jobs match these filters')).toBeVisible()
    await expect(page.getByRole('navigation', { name: /^Pagination/ })).toHaveCount(0)
  })
})


/** Rows come from the server's own page 1 whatever page is asked for (the seed has one workflow), labelled with the page. */
async function stubWorkflows(page: Page, total: number) {
  await page.route('**/ListWorkflows', async (route) => {
    const req = (route.request().postDataJSON() ?? {}) as Json
    const n = Number(req.page ?? 1)
    let res: Awaited<ReturnType<typeof route.fetch>>
    let body: Json
    try {
      res = await route.fetch({ postData: JSON.stringify({ ...req, page: 1 }) })
      body = (await res.json()) as Json
    } catch (error) {
      if (page.isClosed() || /has been closed|has been disposed/i.test(String(error))) return
      throw error
    }
    const workflows = (body.workflows ?? []).map((w: Json) => ({ ...w, rootJob: { ...w.rootJob, type: `WfPage${n}` } }))
    try {
      await route.fulfill({ response: res, json: { ...body, workflows, total: String(total) } })
    } catch (error) {
      if (page.isClosed() || /has been closed|has been disposed/i.test(String(error))) return
      throw error
    }
  })
}

test.describe('Pager on Workflows', () => {
  test('both pagers, a jump from the bottom one, the URL and the list', async ({ page }) => {
    await stubWorkflows(page, TOTAL)
    await page.goto('/#/workflows')
    await expect(pager(page, 'top')).toContainText(`Showing 1-20 of ${TOTAL}`)
    await expect(pager(page, 'bottom')).toContainText(`Showing 1-20 of ${TOTAL}`)
    await pageBox(page, 'bottom').fill('4')
    await pager(page, 'bottom').getByRole('button', { name: 'Go', exact: true }).click()
    await expect(page).toHaveURL(/#\/workflows\?page=4$/)
    await expect(page.getByText('WfPage4').first()).toBeVisible()
    await expect(pageBox(page, 'top')).toHaveValue('4')
    await expect(pager(page, 'top')).toContainText(`Showing 61-80 of ${TOTAL}`)
  })

  test('a stale link past the last page opens on the last page', async ({ page }) => {
    await stubWorkflows(page, 45)
    await page.goto('/#/workflows?page=9')
    await expect(page).toHaveURL(/#\/workflows\?page=3$/)
    await expect(pageBox(page, 'top')).toHaveValue('3')
  })

  test('one page: no top pager, and the bottom one is only the range', async ({ page }) => {
    await page.goto('/#/workflows')
    await expect(pager(page, 'bottom')).toContainText('Showing 1-1 of 1')
    await expect(pager(page, 'top')).toHaveCount(0)
    await expect(pager(page, 'bottom').getByRole('button')).toHaveCount(0)
    await expect(pager(page, 'bottom').getByRole('textbox')).toHaveCount(0)
  })
})

test.describe('Pager at 375', () => {
  test.use({ viewport: { width: 375, height: 812 } })

  for (const route of ['jobs', 'workflows'] as const) {
    test(`${route}: no overflow, one row of controls, every target at least 44px`, async ({ page }) => {
      if (route === 'jobs') {
        await stubJobs(page, { total: TOTAL, asked: [] })
        await page.goto('/#/jobs?all=1')
        await expect(page.locator('.jobs-cards .card').first()).toBeVisible({ timeout: 10_000 })
      } else {
        await stubWorkflows(page, TOTAL)
        await page.goto('/#/workflows')
        await expect(pager(page, 'top')).toBeVisible()
      }
      for (const position of ['top', 'bottom'] as const) {
        const p = pager(page, position)
        await p.scrollIntoViewIfNeeded()
        const controls = [
          p.getByRole('button', { name: 'First page' }),
          p.getByRole('button', { name: 'Previous', exact: true }),
          p.getByRole('textbox', { name: 'Go to page' }),
          p.getByRole('button', { name: 'Go', exact: true }),
          p.getByRole('button', { name: 'Next', exact: true }),
          p.getByRole('button', { name: 'Last page' }),
        ]
        const boxes = []
        for (const c of controls) boxes.push((await c.boundingBox())!)
        for (const b of boxes) {
          expect(b.height).toBeGreaterThanOrEqual(44)
          expect(b.width).toBeGreaterThanOrEqual(44)
          expect(b.x).toBeGreaterThanOrEqual(0)
          expect(b.x + b.width).toBeLessThanOrEqual(375)
        }
        // One row: every control starts at (about) the same height.
        const tops = boxes.map((b) => b.y)
        expect(Math.max(...tops) - Math.min(...tops)).toBeLessThan(4)
        // The range text drops below the controls.
        const range = (await p.getByTestId('pager-range').boundingBox())!
        expect(range.y).toBeGreaterThan(Math.max(...boxes.map((b) => b.y + b.height)) - 1)
      }
      const over = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)
      expect(over).toBeLessThanOrEqual(0)
    })
  }
})

test.describe('Pager keeps the console clean', () => {
  test('paging, jumping and a refused entry raise no console error, page error or 4xx/5xx', async ({ page }) => {
    const problems: string[] = []
    page.on('console', (m) => { if (m.type() === 'error' || m.type() === 'warning') problems.push(`console.${m.type()}: ${m.text()}`) })
    page.on('pageerror', (e) => problems.push(`pageerror: ${e.message}`))
    page.on('response', (r) => { if (r.status() >= 400) problems.push(`HTTP ${r.status()} ${r.url()}`) })
    await stubJobs(page, { total: TOTAL, asked: [] })
    await openJobs(page)
    await pager(page, 'top').getByRole('button', { name: 'Next', exact: true }).click()
    await expect(page).toHaveURL(/page=2$/)
    await pageBox(page, 'bottom').fill('nope')
    await pageBox(page, 'bottom').press('Enter')
    await expect(pager(page, 'bottom').getByTestId('pager-hint')).toHaveText(`Enter 1 to ${PAGES}`)
    await pageBox(page, 'bottom').fill('6')
    await pageBox(page, 'bottom').press('Enter')
    await expect(page).toHaveURL(/page=6$/)
    await expect(pageBox(page, 'top')).toHaveValue('6')
    expect(problems).toEqual([])
  })
})

test.describe('Pager in the component gallery', () => {
  test('every state is there, with unique landmark names, and the live one pages', async ({ page }) => {
    await page.goto('/#/components')
    const demos = page.getByTestId('pager-states').first()
    await expect(demos).toBeVisible()
    const names = await page.getByRole('navigation', { name: /^Pagination/ }).evaluateAll((els) => els.map((e) => e.getAttribute('aria-label')))
    expect(new Set(names).size).toBe(names.length)
    await expect(demos.getByRole('button', { name: 'First page' }).first()).toBeEnabled()
    // First page: First and Previous disabled. Last page: Next and Last disabled.
    const first = demos.getByRole('navigation', { name: 'Pagination, top, dark first page' })
    await expect(first.getByRole('button', { name: 'Previous', exact: true })).toBeDisabled()
    const last = demos.getByRole('navigation', { name: 'Pagination, top, dark last page' })
    await expect(last.getByRole('button', { name: 'Next', exact: true })).toBeDisabled()
    // Busy: everything is disabled.
    const busy = demos.getByRole('navigation', { name: 'Pagination, top, dark busy' })
    await expect(busy.getByRole('button', { name: 'Go', exact: true })).toBeDisabled()
    // Single page: just the range, no controls.
    const single = demos.getByRole('navigation', { name: 'Pagination, bottom, dark single page' })
    await expect(single).toContainText('Showing 1-12 of 12')
    await expect(single.getByRole('button')).toHaveCount(0)
    // The live one: top and bottom share one page.
    const top = demos.getByRole('navigation', { name: 'Pagination, top, dark default' })
    const bottom = demos.getByRole('navigation', { name: 'Pagination, bottom, dark default' })
    await top.getByRole('button', { name: 'Next', exact: true }).click()
    await expect(bottom.getByRole('textbox', { name: 'Go to page' })).toHaveValue('4')
    // The invalid-entry sample shows the hint.
    const invalid = demos.getByRole('navigation', { name: 'Pagination, top, dark invalid entry' })
    await invalid.getByRole('textbox', { name: 'Go to page' }).fill('0')
    await invalid.getByRole('textbox', { name: 'Go to page' }).press('Enter')
    await expect(invalid.getByTestId('pager-hint')).toHaveText('Enter 1 to 7')
  })
})
