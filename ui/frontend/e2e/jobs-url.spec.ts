import { test, expect, type Page } from '@playwright/test'

// I3: the Jobs page. URL is the source of truth for filters; rows are links;
// layout holds at 1280 and 375. Read-only: bulk mutations live in z-jobs-bulk.spec.ts
// so they run after everything that counts rows.

const select = (page: Page) => page.getByLabel('Filter by status')
const rows = (page: Page) => page.locator('.jobs-table tbody tr.job-row')
const badges = (page: Page) => page.locator('.jobs-table tbody .status')

// '/#/jobs?all=1' is the deliberate unfiltered view: a bare '/#/jobs' opens on Needs attention while anything has failed.
async function open(page: Page, hash = '/#/jobs?all=1') {
  await page.goto(hash)
  await page.waitForSelector('.jobs-table, .empty, .jobs-cards', { timeout: 10_000 })
  await expect(page.locator('.skeleton-row')).toHaveCount(0)
}

/** Opens "More filters" (tenant, type, metadata, time range) on a wide screen; it opens itself when one of them is active. */
async function openMore(page: Page) {
  const button = page.getByRole('button', { name: /^More filters/ })
  if ((await button.getAttribute('aria-expanded')) !== 'true') await button.click()
  await expect(button).toHaveAttribute('aria-expanded', 'true')
}

async function expectAllBadges(page: Page, pattern: RegExp) {
  // Rows arrive after the filter is applied: wait for them (a state), then check every one.
  await expect.poll(() => badges(page).count()).toBeGreaterThan(0)
  const n = await badges(page).count()
  for (let i = 0; i < n; i++) await expect(badges(page).nth(i)).toHaveText(pattern)
}

test.describe('Jobs: URL is the source of truth', () => {
  test('a status deep link preselects the option and filters (audit bug)', async ({ page }) => {
    await open(page, '/#/jobs?status=failed')
    await expect(select(page)).toHaveValue('failed')
    await expectAllBadges(page, /^(failed|Dead-lettered)$/)
    // The status select shows the choice, so there is no chip repeating it on a wide screen.
    await expect(page.getByRole('group', { name: 'Active filters' })).toHaveCount(0)
  })

  test('choosing a status writes the hash', async ({ page }) => {
    await open(page)
    await select(page).selectOption('failed')
    await expect(page).toHaveURL(/#\/jobs\?status=failed$/)
    await select(page).selectOption('')
    // A deliberate "All statuses" is kept in the URL, or a reload would reopen on Needs attention.
    await expect(page).toHaveURL(/#\/jobs\?all=1$/)
  })

  test('Back and Forward restore filters and rows', async ({ page }) => {
    await open(page)
    await select(page).selectOption('failed')
    await expect(page).toHaveURL(/status=failed/)
    await select(page).selectOption('paused')
    await expect(page).toHaveURL(/status=paused/)
    await expectAllBadges(page, /^paused$/)

    await page.goBack()
    await expect(page).toHaveURL(/status=failed/)
    await expect(select(page)).toHaveValue('failed')
    await expectAllBadges(page, /^(failed|Dead-lettered)$/)

    await page.goBack()
    await expect(page).toHaveURL(/#\/jobs\?all=1$/)
    await expect(select(page)).toHaveValue('')

    await page.goForward()
    await expect(select(page)).toHaveValue('failed')
  })

  test('editing the hash in place re-parses it', async ({ page }) => {
    await open(page)
    await page.evaluate(() => { window.location.hash = '#/jobs?status=paused&queue=default' })
    await expect(select(page)).toHaveValue('paused')
    await expect(page.getByLabel('Filter by queue')).toHaveValue('default')
    await expectAllBadges(page, /^paused$/)
  })

  test('typing rewrites the entry (no Back steps); discrete choices push', async ({ page }) => {
    await open(page)
    const before = await page.evaluate(() => history.length)
    await page.getByLabel('Search jobs').pressSequentially('Send', { delay: 60 })
    await expect(page).toHaveURL(/q=Send/)
    expect(await page.evaluate(() => history.length)).toBe(before)
    await select(page).selectOption('pending')
    await expect(page).toHaveURL(/status=pending/)
    expect(await page.evaluate(() => history.length)).toBe(before + 1)
  })

  test('malformed query strings load the default view, quietly', async ({ page }) => {
    const errors: string[] = []
    page.on('pageerror', (e) => errors.push(e.message))
    await open(page, '/#/jobs?status=nope&page=-3&since=zzz&meta=bad&sort=x:y')
    await expect(select(page)).toHaveValue('')
    await expect(rows(page).first()).toBeVisible()
    expect(errors).toEqual([])
  })

  test('sorting writes sort=key:dir and sets aria-sort', async ({ page }) => {
    await open(page)
    await page.getByRole('button', { name: /^Job/ }).click()
    await expect(page).toHaveURL(/sort=type%3Aasc/)
    await expect(page.getByRole('columnheader', { name: /^Job/ })).toHaveAttribute('aria-sort', 'ascending')
    await page.getByRole('button', { name: /^Job/ }).click()
    await expect(page.getByRole('columnheader', { name: /^Job/ })).toHaveAttribute('aria-sort', 'descending')
    await expect(page.getByRole('columnheader', { name: /^Queue/ })).toHaveAttribute('aria-sort', 'none')
  })
})

test.describe('Jobs: status semantics', () => {
  test('Failed, Dead-lettered and Needs attention are separate options', async ({ page }) => {
    await open(page)
    const labels = await select(page).locator('option').allTextContents()
    expect(labels).toEqual(expect.arrayContaining(['Needs attention', 'Failed', 'Dead-lettered']))
    // I6: the select shows short words (long ones were cut off at 1280); the explanation is each option's tooltip.
    const titles = await select(page).locator('option').evaluateAll((os) => Object.fromEntries(os.map((o) => [o.textContent, o.getAttribute('title')])))
    expect(titles['Failed']).toMatch(/dead-lettered/)
    expect(titles['Needs attention']).toMatch(/dead-lettered/)
  })

  test('Needs attention lists failed and dead-lettered together and its link is the shell default', async ({ page }) => {
    await open(page, '/#/jobs?status=attention')
    await expect(select(page)).toHaveValue('attention')
    await expectAllBadges(page, /^(failed|Dead-lettered)$/)
    const kinds = new Set(await badges(page).allTextContents())
    expect(kinds).toEqual(new Set(['failed', 'Dead-lettered']))
  })

  test('Dead-lettered shows only dead-lettered rows', async ({ page }) => {
    await open(page, '/#/jobs?status=dead-lettered')
    await expectAllBadges(page, /^Dead-lettered$/)
  })

  test('the shell failed chip still lands on a preselected Failed filter', async ({ page }) => {
    await page.goto('/#/')
    await page.locator('[data-testid="shell-status"] a[href="#/jobs?status=failed"]').first().click()
    await page.waitForSelector('.jobs-table', { timeout: 10_000 })
    await expect(page).toHaveURL(/#\/jobs\?status=failed/)
    await expect(select(page)).toHaveValue('failed')
  })
})

test.describe('Jobs: time range and metadata', () => {
  test('a range preset is sent as since, written to the URL and shown as a chip', async ({ page }) => {
    await open(page)
    await openMore(page)
    const request = page.waitForRequest((r) => r.url().endsWith('/ListJobs') && /"since"/.test(r.postData() ?? ''))
    await page.getByRole('button', { name: 'Last 24h', exact: true }).click()
    const body = JSON.parse((await request).postData() ?? '{}')
    expect(Date.parse(body.since)).toBeGreaterThan(Date.now() - 25 * 3_600_000)
    expect(Date.parse(body.since)).toBeLessThan(Date.now() - 23 * 3_600_000)
    await expect(page).toHaveURL(/since=24h/)
    await expect(page.getByRole('button', { name: 'Last 24h', exact: true })).toHaveAttribute('aria-pressed', 'true')
  })

  test('a custom window with nothing in it shows the filtered empty state, and Clear recovers', async ({ page }) => {
    await open(page)
    await openMore(page)
    await page.getByRole('button', { name: 'Custom' }).click()
    await page.getByLabel('From (created at or after)').fill('2099-01-01T00:00')
    await expect(page).toHaveURL(/since=2099/)
    await expect(page.getByText('No jobs match these filters')).toBeVisible()
    await page.getByRole('button', { name: 'Clear all filters' }).click()
    await expect(rows(page).first()).toBeVisible()
    await expect(page).toHaveURL(/#\/jobs\?all=1$/)
  })

  test('metadata key:value filters, is sent as meta_contains, and bad input is called out', async ({ page }) => {
    await open(page)
    await openMore(page)
    const total = await rows(page).count()
    const request = page.waitForRequest((r) => r.url().endsWith('/ListJobs') && /metaContains/.test(r.postData() ?? ''))
    await page.getByLabel('Filter by metadata, key:value').fill('team:payments')
    expect(JSON.parse((await request).postData() ?? '{}').metaContains).toEqual({ team: 'payments' })
    await expect(page).toHaveURL(/meta=team%3Apayments/)
    await expect.poll(() => rows(page).count()).toBeLessThan(total)

    await page.getByLabel('Filter by metadata, key:value').fill('team:payments nonsense')
    await expect(page.getByText(/Ignored: nonsense/)).toBeVisible()
    await expect(page.getByLabel('Filter by metadata, key:value')).toHaveAttribute('aria-invalid', 'true')
  })

  test('removing a chip clears only that filter', async ({ page }) => {
    await open(page, '/#/jobs?status=pending&until=10m&queue=default')
    await page.getByRole('button', { name: 'Remove filter older than 10m' }).click()
    await expect(page).toHaveURL(/#\/jobs\?status=pending&queue=default$/)
  })
})

test.describe('Jobs: rows are real links and keyboard works', () => {
  test('the job cell is an anchor to the detail route that opens in a new tab', async ({ page, context }) => {
    await open(page)
    const link = rows(page).first().locator('a.job-link')
    await expect(link).toHaveAttribute('href', /^#\/jobs\/[0-9a-f-]{36}$/)
    const popup = context.waitForEvent('page')
    await link.click({ button: 'middle' })
    const tab = await popup
    await expect(tab).toHaveURL(/#\/jobs\/[0-9a-f-]{36}$/)
    await tab.close()
    await expect(page).toHaveURL(/#\/jobs\?all=1$/)
  })

  test('a plain click anywhere on the row opens it, but a text selection or a control does not', async ({ page }) => {
    await open(page)
    const row = rows(page).first()
    await row.locator('.queue').evaluate((el) => {
      const range = document.createRange()
      range.selectNodeContents(el)
      const sel = window.getSelection()!
      sel.removeAllRanges()
      sel.addRange(range)
    })
    await row.locator('.queue').click()
    await expect(page).toHaveURL(/#\/jobs\?all=1$/)
    await page.evaluate(() => window.getSelection()?.removeAllRanges())

    await row.locator('input[type="checkbox"]').check()
    await expect(page).toHaveURL(/#\/jobs\?all=1$/)
    await row.locator('input[type="checkbox"]').uncheck()

    await row.locator('.queue').click()
    await expect(page).toHaveURL(/#\/jobs\/[0-9a-f-]{36}$/)
  })

  test('j/k move between rows, x selects, Enter opens, ? shows shortcuts, Escape clears', async ({ page }) => {
    await open(page)
    await page.locator('h1').click()
    await page.keyboard.press('j')
    await expect(rows(page).nth(0).locator('a.job-link')).toBeFocused()
    await page.keyboard.press('j')
    await expect(rows(page).nth(1).locator('a.job-link')).toBeFocused()
    await page.keyboard.press('k')
    await expect(rows(page).nth(0).locator('a.job-link')).toBeFocused()

    await page.keyboard.press('x')
    await expect(page.getByTestId('bulk-count')).toContainText('1')
    await expect(rows(page).nth(0)).toHaveAttribute('aria-selected', 'true')
    await page.keyboard.press('Escape')
    await expect(page.getByTestId('bulk-bar')).toHaveCount(0)

    await page.keyboard.press('?')
    const dialog = page.getByRole('dialog', { name: 'Keyboard shortcuts' })
    await expect(dialog).toBeVisible()
    await page.keyboard.press('Escape')
    await expect(dialog).toHaveCount(0)

    await page.keyboard.press('Enter')
    await expect(page).toHaveURL(/#\/jobs\/[0-9a-f-]{36}$/)
  })

  test('shortcuts stand down while typing and do not collide with the command palette', async ({ page }) => {
    await open(page)
    await page.getByLabel('Search jobs').click()
    await page.keyboard.type('jjxk?')
    await expect(page.getByLabel('Search jobs')).toHaveValue('jjxk?')
    await expect(page.getByRole('dialog')).toHaveCount(0)
    await expect(page.getByTestId('bulk-bar')).toHaveCount(0)
    await page.locator('h1').click()
    await page.keyboard.press('Control+k')
    await expect(page.getByRole('dialog').first()).toBeVisible()
    await expect(page.getByRole('dialog', { name: 'Keyboard shortcuts' })).toHaveCount(0)
  })
})

test.describe('Jobs: desktop layout (1280)', () => {
  test.use({ viewport: { width: 1280, height: 800 } })

  test('the Actions column is not clipped and the table does not scroll sideways', async ({ page }) => {
    await open(page, '/#/jobs?status=failed')
    const wrap = page.locator('.table-scroll')
    const [scroll, client] = await wrap.evaluate((el) => [el.scrollWidth, el.clientWidth])
    expect(scroll).toBeLessThanOrEqual(client)
    const box = await wrap.boundingBox()
    const action = await rows(page).first().locator('.overflow-trigger').boundingBox()
    expect(action!.x + action!.width).toBeLessThanOrEqual(box!.x + box!.width + 0.5)
    expect(box!.x + box!.width).toBeLessThanOrEqual(1280)
  })

  test('Age and Created are one column: age first, absolute time second', async ({ page }) => {
    await open(page)
    await expect(page.getByRole('columnheader', { name: 'Created' })).toHaveCount(0)
    const age = rows(page).first().locator('td.age')
    await expect(age.locator('.age-heat')).toContainText('ago')
    await expect(age.locator('.created')).toHaveText(/\d/)
    await expect(age).toHaveAttribute('title', /\d/)
  })

  test('copy-id is hover/focus only and still reachable from the keyboard', async ({ page }) => {
    await open(page)
    const row = rows(page).first()
    const copy = row.locator('.row-copy')
    await expect(copy).toHaveCSS('opacity', '0')
    await row.hover()
    await expect(copy).toHaveCSS('opacity', '1')
    await page.mouse.move(0, 0)
    await row.locator('a.job-link').focus()
    await page.keyboard.press('Tab')
    await expect(row.locator('.copy-button')).toBeFocused()
    await expect(copy).toHaveCSS('opacity', '1')
  })

  test('one primary action plus an overflow menu per row', async ({ page }) => {
    await open(page, '/#/jobs?status=failed')
    const row = rows(page).first()
    expect(await row.locator('.actions button:not(.overflow-trigger)').count()).toBe(1)
    await row.locator('.overflow-trigger').click()
    await expect(row.getByRole('button', { name: /^Delete/ })).toBeVisible()
    await page.keyboard.press('Escape')
    await expect(row.getByRole('button', { name: /^Delete/ })).toHaveCount(0)
  })

  test('row height is the same with and without an error line', async ({ page }) => {
    await open(page, '/#/jobs?status=failed')
    const failed = await rows(page).evaluateAll((els) => els.map((e) => Math.round(e.getBoundingClientRect().height)))
    await open(page, '/#/jobs?status=pending')
    const pending = await rows(page).evaluateAll((els) => els.map((e) => Math.round(e.getBoundingClientRect().height)))
    const all = [...failed, ...pending]
    expect(new Set(all).size).toBe(1)
  })

  test('age is coloured only for pending and running jobs; pending is the quieter badge', async ({ page }) => {
    await open(page, '/#/jobs?status=attention')
    const n = await rows(page).count()
    for (let i = 0; i < n; i++) await expect(rows(page).nth(i).locator('.age-heat')).toHaveClass(/level-neutral/)
    await open(page, '/#/jobs?status=pending')
    await expect(page.locator('.jobs-table .age-heat.level-warn, .jobs-table .age-heat.level-danger').first()).toBeVisible()
    const pendingBg = await page.locator('.jobs-table .status-pending').first().evaluate((el) => getComputedStyle(el).backgroundColor)
    expect(pendingBg).toBe('rgba(0, 0, 0, 0)')
    await open(page, '/#/jobs?status=failed')
    const failedBg = await page.locator('.jobs-table .status-failed').first().evaluate((el) => getComputedStyle(el).backgroundColor)
    expect(failedBg).not.toBe('rgba(0, 0, 0, 0)')
  })

  test('sort headers and error toggles have at least a 24px hit area', async ({ page }) => {
    await open(page, '/#/jobs?status=failed')
    for (const button of await page.locator('th button.sort').all()) {
      const box = await button.boundingBox()
      expect(box!.height).toBeGreaterThanOrEqual(24)
    }
    for (const toggle of await page.locator('.error-peek-toggle').all()) {
      const box = await toggle.boundingBox()
      expect(box!.height).toBeGreaterThanOrEqual(24)
    }
  })

  test('chips on desktop are only for filters no control shows', async ({ page }) => {
    // Only what no control spells out gets a chip at this width: here the "older than" bound.
    await open(page, '/#/jobs?status=pending&queue=default&until=10m')
    await expect(page.getByRole('group', { name: 'Active filters' }).getByRole('button')).toHaveCount(1)
    await open(page, '/#/jobs?status=pending&queue=default')
    await expect(page.getByRole('group', { name: 'Active filters' })).toHaveCount(0)
  })
})

test.describe('Jobs: phone layout (375)', () => {
  test.use({ viewport: { width: 375, height: 812 } })

  test('rows become cards with type, status, queue, age, attempts and an action; nothing scrolls sideways', async ({ page }) => {
    await open(page, '/#/jobs?status=pending')
    await expect(page.locator('.jobs-table')).toHaveCount(0)
    const card = page.locator('.jobs-cards .card').first()
    await expect(card.locator('a.job-link')).toBeVisible()
    await expect(card.locator('.status')).toBeVisible()
    await expect(card).toContainText('Queue')
    await expect(card).toContainText('Age')
    await expect(card).toContainText('Attempts')
    await expect(card.locator('.btn-pause')).toBeVisible()
    const overflow = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth)
    expect(overflow).toBeLessThanOrEqual(0)
  })

  test('filters collapse behind a Filters button with a count and removable chips', async ({ page }) => {
    await open(page)
    await expect(page.locator('.filters')).toHaveCount(0)
    const toggle = page.getByRole('button', { name: /^Filters/ })
    await expect(toggle).toHaveAttribute('aria-expanded', 'false')
    await toggle.click()
    await expect(page.locator('.filters')).toBeVisible()
    await select(page).selectOption('failed')
    await expect(toggle).toContainText('1')
    const chip = page.getByRole('button', { name: 'Remove filter status: Failed' })
    await expect(chip).toBeVisible()
    await chip.click()
    await expect(page).toHaveURL(/#\/jobs\?all=1$/)
    const overflow = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth)
    expect(overflow).toBeLessThanOrEqual(0)
  })
})

test.describe('Jobs: saved views', () => {
  test('the quick views are the preset row, and the Views menu holds only saved ones (D13)', async ({ page }) => {
    await open(page)
    const presets = page.getByTestId('presets')
    for (const name of ['Needs attention', 'Stuck pending', 'Running', 'All']) await expect(presets.getByRole('button', { name: new RegExp(`^${name}`) })).toBeVisible()
    await presets.getByRole('button', { name: /^Stuck pending/ }).click()
    await expect(page).toHaveURL(/status=pending&until=10m/)
    // Earlier specs pause or delete pending jobs, so by now the "older than 10m" set may be empty:
    // every row that IS there must be pending, and an empty set shows the filtered empty state.
    await expect(rows(page).first().or(page.getByText('No jobs match these filters'))).toBeVisible()
    for (const text of await badges(page).allTextContents()) expect(text).toBe('pending')
    // I6: the pressed preset IS this filter, so no chip repeats it (a chip is for what no control already shows).
    await expect(presets.getByRole('button', { name: /^Stuck pending/ })).toHaveAttribute('aria-pressed', 'true')
    await expect(page.getByRole('button', { name: 'Remove filter older than 10m' })).toHaveCount(0)

    await page.getByRole('button', { name: /^Views/ }).click()
    const panel = page.getByRole('group', { name: 'Saved views' })
    await expect(panel).not.toContainText('Needs attention')
    await expect(panel).not.toContainText('Stuck pending')
    await expect(panel).toContainText('None yet')
  })

  test('a named view is saved, survives a reload, applies, and deletes', async ({ page }) => {
    await open(page, '/#/jobs?status=paused&queue=emails')
    await page.getByRole('button', { name: /^Views/ }).click()
    await page.getByLabel('Name for the saved view').fill('My paused emails')
    await page.getByRole('button', { name: 'Save', exact: true }).click()
    // A real reload: page.goto to a same-document hash would keep the component's state.
    await page.goto('about:blank')
    await open(page)
    await page.getByRole('button', { name: /^Views/ }).click()
    await page.getByRole('button', { name: 'My paused emails', exact: true }).click()
    await expect(page).toHaveURL(/status=paused&queue=emails/)
    await page.getByRole('button', { name: /^Views/ }).click()
    await page.getByRole('button', { name: 'Delete saved view My paused emails' }).click()
    await expect(page.getByRole('button', { name: 'My paused emails', exact: true })).toHaveCount(0)
  })

  test('with browser storage blocked the menu still works and nothing throws', async ({ page }) => {
    const problems: string[] = []
    page.on('pageerror', (e) => problems.push(e.message))
    await page.addInitScript(() => {
      Object.defineProperty(window, 'localStorage', { get() { throw new DOMException('blocked', 'SecurityError') } })
    })
    await open(page)
    await page.getByTestId('presets').getByRole('button', { name: /^Running/ }).click()
    await expect(page).toHaveURL(/status=running/)
    await page.getByRole('button', { name: /^Views/ }).click()
    await page.getByLabel('Name for the saved view').fill('Session only')
    await page.getByRole('button', { name: 'Save', exact: true }).click()
    await expect(page.getByRole('button', { name: 'Session only', exact: true })).toBeVisible()
    await page.getByRole('button', { name: 'Session only', exact: true }).click()
    await expect(page).toHaveURL(/status=running/)
    expect(problems).toEqual([])
  })
})

test.describe('Jobs: accessible names and states', () => {
  test('every filter control has a name; the table is named; rows and checkboxes carry type + short id', async ({ page }) => {
    await open(page)
    await openMore(page)
    for (const name of ['Search jobs', 'Filter by status', 'Filter by queue', 'Filter by tenant', 'Filter by job type', 'Filter by metadata, key:value']) {
      await expect(page.getByLabel(name)).toBeVisible()
    }
    await expect(page.getByRole('group', { name: 'Time range' })).toBeVisible()
    await expect(page.getByRole('table', { name: 'Jobs' })).toBeVisible()
    await expect(page.getByLabel('Select all jobs on this page')).toBeVisible()

    const first = rows(page).first()
    const type = (await first.locator('a.job-link').textContent())!.trim()
    const id = (await first.getAttribute('data-job-id'))!
    const box = first.getByRole('checkbox', { name: `Select ${type} ${id.slice(0, 4)}…${id.slice(-4)}` })
    await expect(box).toBeVisible()
    await expect(first).toHaveAttribute('aria-selected', 'false')
    await box.check()
    await expect(first).toHaveAttribute('aria-selected', 'true')
  })
})

// ---- Gate fixes (D1-D12) -------------------------------------------------------------------

/** Clones the first page of a ListJobs answer up to `n` rows so a long table exists without seeding it. */
async function stubRows(page: Page, n: number, tweak?: (job: Record<string, unknown>, i: number) => void) {
  await page.route('**/ListJobs', async (route) => {
    const res = await route.fetch()
    const body = await res.json()
    const base: Record<string, unknown>[] = body.jobs ?? []
    if (base.length === 0) return route.fulfill({ response: res, json: body })
    const jobs = Array.from({ length: n }, (_, i) => {
      const copy = { ...base[i % base.length], id: `00000000-0000-4000-8000-${String(i).padStart(12, '0')}` }
      tweak?.(copy, i)
      return copy
    })
    await route.fulfill({ response: res, json: { ...body, jobs, total: String(n) } })
  })
}

/** WCAG contrast of an element's text colour on its effective background, via canvas colour normalisation. */
async function contrast(locator: import('@playwright/test').Locator): Promise<number> {
  return locator.evaluate((el) => {
    const toRgba = (css: string): [number, number, number, number] => {
      const c = document.createElement('canvas')
      c.width = c.height = 1
      const g = c.getContext('2d', { willReadFrequently: true })!
      g.clearRect(0, 0, 1, 1)
      g.fillStyle = css
      g.fillRect(0, 0, 1, 1)
      const d = g.getImageData(0, 0, 1, 1).data
      return [d[0], d[1], d[2], d[3] / 255]
    }
    let bg: [number, number, number, number] = [0, 0, 0, 0]
    for (let n: Element | null = el; n; n = n.parentElement) {
      const c = toRgba(getComputedStyle(n).backgroundColor)
      if (c[3] > 0.99) { bg = c; break }
    }
    const fg = toRgba(getComputedStyle(el).color)
    const lum = ([r, g, b]: number[]) => {
      const f = (v: number) => { const s = v / 255; return s <= 0.03928 ? s / 12.92 : ((s + 0.055) / 1.055) ** 2.4 }
      return 0.2126 * f(r) + 0.7152 * f(g) + 0.0722 * f(b)
    }
    const [a, b] = [lum(fg), lum(bg)]
    return (Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05)
  })
}

test.describe('Jobs: triage-first (D5)', () => {
  test('a bare #/jobs opens on Needs attention while jobs have failed, and says so', async ({ page }) => {
    await page.goto('/#/jobs')
    await expect(page).toHaveURL(/#\/jobs\?status=attention$/)
    await expect(select(page)).toHaveValue('attention')
    await expect(page.getByTestId('presets').getByRole('button', { name: /^Needs attention/ })).toHaveAttribute('aria-pressed', 'true')
    await expect(page.getByTestId('default-note')).toContainText('Opened on Needs attention because jobs have failed')
    await expect.poll(async () => (await badges(page).count()) > 0).toBe(true)
    await expectAllBadges(page, /^(failed|Dead-lettered)$/)
  })

  test('an explicit all=1 link and the All preset are never rewritten', async ({ page }) => {
    await page.goto('/#/jobs?all=1')
    await page.waitForSelector('.jobs-table')
    await expect(page).toHaveURL(/#\/jobs\?all=1$/)
    await expect(select(page)).toHaveValue('')
    const kinds = new Set(await badges(page).allTextContents())
    expect(kinds.size).toBeGreaterThan(1)
    await page.getByTestId('presets').getByRole('button', { name: 'Running' }).click()
    await expect(page).toHaveURL(/status=running/)
    await page.getByTestId('presets').getByRole('button', { name: 'All', exact: true }).click()
    await expect(page).toHaveURL(/#\/jobs\?all=1$/)
  })

  test('the preset row carries the status strip counts', async ({ page }) => {
    await open(page)
    const failed = page.getByTestId('presets').getByRole('button', { name: /^Needs attention/ })
    await expect(failed).toHaveText(/Needs attention\s*\d+/)
    await expect(page.getByTestId('presets').getByRole('button', { name: /^Running\s*\d+/ })).toBeVisible()
  })

  test('the failed view groups identical failures and a group filters by type, without reordering rows', async ({ page }) => {
    await open(page, '/#/jobs?status=failed')
    const summary = page.getByTestId('failure-summary')
    await expect(summary.getByRole('button').first()).toHaveText(/^\S+ ×\d+$/)
    const before = await rows(page).evaluateAll((els) => els.map((e) => (e as HTMLElement).dataset.jobId))
    const type = (await summary.getByRole('button').first().textContent())!.replace(/ ×\d+$/, '')
    await summary.getByRole('button').first().click()
    await expect(page).toHaveURL(new RegExp(`type=${type}`))
    const after = await rows(page).evaluateAll((els) => els.map((e) => (e as HTMLElement).dataset.jobId))
    expect(after.every((id) => before.includes(id))).toBe(true)
    expect(after).toEqual(before.filter((id) => after.includes(id)))
    await expect(summary).toHaveCount(0)
  })

  test('the error line is 13px and clears 4.5:1 in both themes', async ({ page }) => {
    for (const theme of ['dark', 'light']) {
      await open(page, '/#/jobs?status=failed')
      await page.evaluate((t) => document.documentElement.setAttribute('data-theme', t), theme)
      const toggle = page.locator('.error-peek-toggle').first()
      await expect(toggle).toHaveCSS('font-size', '13px')
      expect(await contrast(toggle)).toBeGreaterThanOrEqual(4.5)
    }
  })
})

test.describe('Jobs: gate fixes', () => {
  test('a running job is not amber, and the age cell says when it would be (D6)', async ({ page }) => {
    await open(page, '/#/jobs?status=running')
    const n = await rows(page).count()
    let neutral = 0
    for (let i = 0; i < n; i++) {
      const row = rows(page).nth(i)
      const age = (await row.locator('.age-heat').textContent())!
      const minutes = /(\d+)d/.test(age) ? 1440 : /(\d+)h(\d+)m/.test(age) ? Number(/(\d+)h/.exec(age)![1]) * 60 + Number(/h(\d+)m/.exec(age)![1]) : /(\d+)m/.test(age) ? Number(/(\d+)m/.exec(age)![1]) : 0
      // Healthy: under 30 minutes is neutral, however busy the queue is. Past it, the title says why it is coloured.
      if (minutes < 30) {
        await expect(row.locator('.age-heat')).toHaveClass(/level-neutral/)
        neutral++
      } else {
        // Past 30 minutes it is amber; red is reserved for 6 hours (nothing in the seed is that old).
        await expect(row.locator('.age-heat')).toHaveClass(/level-warn/)
        await expect(row.locator('.age-heat')).not.toHaveClass(/level-danger/)
      }
      await expect(row.locator('td.age')).toHaveAttribute('title', /Running for over 30 minutes: may be stuck/)
    }
    expect(neutral).toBeGreaterThan(0)
    await open(page, '/#/jobs?status=pending')
    await expect(rows(page).first().locator('td.age')).toHaveAttribute('title', /Pending for over 2 minutes is amber/)
  })

  test('a failed load shows one message and one retry, no pager, no toast (D7)', async ({ page }) => {
    await page.route('**/ListJobs', (r) => r.fulfill({ status: 500, contentType: 'application/json', body: '{"code":"internal","message":"boom"}' }))
    await page.goto('/#/jobs?all=1')
    await expect(page.getByText('Could not load jobs')).toBeVisible()
    await expect(page.getByText('The server hit an error while loading jobs.')).toBeVisible()
    // The raw message is behind a collapsed Details.
    await expect(page.getByText('[internal] boom')).toBeHidden()
    await page.getByText('Details', { exact: true }).click()
    await expect(page.getByText('[internal] boom')).toBeVisible()
    await expect(page.getByText('[internal] boom')).toHaveCount(1)
    await expect(page.getByRole('button', { name: 'Try again' })).toHaveCount(1)
    await expect(page.getByRole('button', { name: 'Retry', exact: true })).toHaveCount(0)
    await expect(page.getByText(/Showing \d+-\d+ of/)).toHaveCount(0)
    await expect(page.getByText(/Page \d+ of/)).toHaveCount(0)
    await expect(page.locator('.toast-err')).toHaveCount(0)
    await expect(page.getByRole('alert')).toHaveCount(0)
  })

  test('while loading there is no "Showing 0-0 of 0" (D7)', async ({ page }) => {
    await page.route('**/ListJobs', async (route) => { await new Promise((r) => setTimeout(r, 800)); await route.continue() })
    await page.goto('/#/jobs?all=1')
    await expect(page.locator('.skeleton-row').first()).toBeVisible()
    await expect(page.getByText(/Showing \d+-\d+ of/)).toHaveCount(0)
    await expect(rows(page).first()).toBeVisible({ timeout: 10_000 })
    await expect(page.getByText(/Showing 1-\d+ of/).first()).toBeVisible()
    await expect(page.getByText(/Showing 1-\d+ of/)).toHaveCount(2)
  })

  test('explanatory sentences are tooltips, not permanent text (D8)', async ({ page }) => {
    await open(page, '/#/jobs?status=failed')
    await expect(page.getByText(/Failed jobs include dead-lettered/)).toHaveCount(0)
    // I6: the sentence moved to the Age column header (no stranded "i" button); the table caption still says it for assistive tech.
    await expect(page.getByLabel('About sorting and age colours')).toHaveCount(0)
    await expect(page.locator('.jobs-table caption')).toContainText('sort the full result set')
    const labels = await select(page).locator('option').allTextContents()
    expect(labels).toContain('Failed')
  })

  test('keyboard focus rings the whole row, not just the link (D9)', async ({ page }) => {
    await open(page)
    await page.locator('h1').click()
    await page.keyboard.press('j')
    const row = rows(page).first()
    await expect(row.locator('a.job-link')).toBeFocused()
    await expect(row).toHaveCSS('outline-style', 'solid')
    await expect(row).toHaveCSS('outline-width', '2px')
    await expect(row.locator('a.job-link')).toHaveCSS('outline-style', 'none')
  })

  test('the segmented control, Views and Clear share the control language, and focus shows (D11)', async ({ page }) => {
    await open(page)
    await openMore(page)
    // Clear filters exists only while something is filtered.
    await expect(page.getByRole('button', { name: 'Clear filters', exact: true })).toHaveCount(0)
    await page.getByLabel('Filter by queue').fill('default')
    await expect(page.getByRole('button', { name: 'Clear filters', exact: true })).toBeVisible()
    await expect(page.getByLabel('Filter by metadata, key:value')).toHaveAttribute('placeholder', 'key:value (e.g. team:payments)')
    const search = page.getByLabel('Search jobs')
    const border = await search.evaluate((el) => getComputedStyle(el).borderTopColor)
    await expect(page.getByRole('button', { name: /^Views/ })).toHaveCSS('border-top-color', border)
    await expect(page.getByRole('group', { name: 'Time range' })).toHaveCSS('border-top-color', border)
    await page.locator('h1').click()
    for (let i = 0; i < 40; i++) {
      await page.keyboard.press('Tab')
      if (await page.evaluate(() => document.activeElement?.getAttribute('aria-label') === 'Last 24h')) break
    }
    const seg = page.getByRole('button', { name: 'Last 24h', exact: true })
    await expect(seg).toBeFocused()
    await expect(seg).toHaveCSS('outline-style', 'solid')
    const offset = await seg.evaluate((el) => parseFloat(getComputedStyle(el).outlineOffset))
    expect(offset).toBeLessThan(0)
  })
})

test.describe('Jobs: bulk bar (D1-D4, D12)', () => {
  test('the bar and the delete confirm name scope and consequence (D1)', async ({ page }) => {
    await open(page, '/#/jobs?status=pending')
    await rows(page).nth(0).locator('input[type="checkbox"]').check()
    await rows(page).nth(1).locator('input[type="checkbox"]').check()
    const bar = page.getByTestId('bulk-bar')
    await expect(bar).toContainText('2 selected · 2 pending')
    // Density: count and a one-line breakdown. Queues, types and the clearing rule are in the tooltip.
    await expect(bar).toHaveAttribute('title', /queues?: .*cleared when the filters, sort or page change/)
    await expect(bar).toHaveAttribute('title', /all on this page/)
    expect((await page.getByTestId('bulk-count').boundingBox())!.height).toBeLessThan(40)
    await page.locator('.bulk-delete').click()
    const dialog = page.getByRole('dialog')
    await expect(dialog).toContainText('Delete 2 pending jobs permanently')
    // True for THIS selection only: scope bullets, and no running-job warning because none is selected.
    // One title rule: with at most two statuses they are in the title, and the bullets do not repeat them.
    await expect(dialog.getByRole('heading')).toHaveText('Delete 2 pending jobs permanently')
    await expect(page.getByTestId('delete-scope')).toContainText(/Queues?: /)
    await expect(page.getByTestId('delete-scope')).not.toContainText('pending')
    await expect(dialog).toContainText('Job states are checked when you confirm; the server does not re-check them')
    await expect(dialog).not.toContainText('running')
    await expect(page.getByTestId('active-excluded')).toHaveCount(0)
    await expect(dialog.locator('.blast-radius')).toHaveCount(0)
    await page.screenshot({ path: test.info().outputPath('delete-confirm.png') })
  })

  test('selecting failed jobs says what Retry does (D1/D2)', async ({ page }) => {
    await open(page, '/#/jobs?status=failed')
    await rows(page).nth(0).locator('input[type="checkbox"]').check()
    await expect(page.getByTestId('retry-wrap')).toHaveAttribute('title', /Retry 1 job: restarts from the beginning, checkpoints cleared/)
    await expect(page.locator('.bulk-retry')).toBeEnabled()
  })

  test('the delete button is a solid danger fill with 4.5:1 text in light and dark (D12)', async ({ page }) => {
    for (const theme of ['light', 'dark']) {
      await open(page, '/#/jobs?status=pending')
      await page.evaluate((t) => document.documentElement.setAttribute('data-theme', t), theme)
      await rows(page).first().locator('input[type="checkbox"]').check()
      const del = page.locator('.bulk-delete')
      // Measure the settled paint: the button's fill transitions in when the bar opens.
      await expect.poll(() => del.evaluate((el) => el.getAnimations().length)).toBe(0)
      const bg = await del.evaluate((el) => getComputedStyle(el).backgroundColor)
      expect(bg).not.toBe('rgba(0, 0, 0, 0)')
      expect(await contrast(del)).toBeGreaterThanOrEqual(4.5)
    }
  })

  test('on a 60-row table the bar stays in view while scrolled, at 1280 (D3)', async ({ page }) => {
    await page.setViewportSize({ width: 1280, height: 800 })
    await stubRows(page, 60)
    await open(page, '/#/jobs?all=1')
    await expect(rows(page)).toHaveCount(60)
    await rows(page).first().locator('input[type="checkbox"]').check()
    await page.evaluate(() => window.scrollTo(0, document.body.scrollHeight))
    await expect.poll(async () => page.evaluate(() => window.scrollY)).toBeGreaterThan(500)
    const box = (await page.getByTestId('bulk-bar').boundingBox())!
    expect(box.y).toBeGreaterThanOrEqual(56) // below the sticky ticker (--chrome-h)
    expect(box.y + box.height).toBeLessThanOrEqual(800)
    await page.screenshot({ path: test.info().outputPath('bar-sticky-1280.png') })
  })

  test('on a 60-row list at 375 the bar is fixed above the bottom nav, buttons and targets are 44px (D3/D4)', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 812 })
    await stubRows(page, 60)
    await open(page, '/#/jobs?all=1')
    await expect(page.locator('.jobs-cards .card')).toHaveCount(60)
    await page.locator('.jobs-cards .card').first().locator('input[type="checkbox"]').check()
    await page.evaluate(() => window.scrollTo(0, document.body.scrollHeight))
    const bar = page.getByTestId('bulk-bar')
    await expect(bar).toBeVisible()
    const box = (await bar.boundingBox())!
    // The bottom tab bar, by its name: the list's own pager is a <nav> too, and is not what the bar must clear.
    const nav = (await page.getByRole('navigation', { name: 'Primary' }).last().boundingBox())
    expect(box.y + box.height).toBeLessThanOrEqual(812 - 56 + 0.5)
    if (nav) expect(box.y + box.height).toBeLessThanOrEqual(nav.y + 0.5)
    for (const sel of ['.bulk-retry', '.bulk-delete', '.bulk-clear']) {
      const b = (await page.locator(sel).boundingBox())!
      expect(b.height, sel).toBeGreaterThanOrEqual(44)
    }
    const clear = (await page.locator('.bulk-clear').boundingBox())!
    expect(clear.height).toBeLessThan(60) // one line
    await page.screenshot({ path: test.info().outputPath('bar-sticky-375.png') })
  })

  test('card controls, checkboxes and chip dismiss are 44px targets at 375 (D4)', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 812 })
    // (a queue filter, so a chip shows: the pressed Stuck pending preset would hide its own status and age chips)
    await open(page, '/#/jobs?status=pending&until=10m&queue=default')
    const card = page.locator('.jobs-cards .card').first()
    for (const target of [card.locator('.btn-pause'), card.locator('.overflow-trigger'), card.locator('label.hit'), page.getByRole('button', { name: /^Remove filter/ }).first()]) {
      const b = (await target.boundingBox())!
      expect(b.height).toBeGreaterThanOrEqual(44)
      expect(b.width).toBeGreaterThanOrEqual(44)
    }
  })

  test('a card gets the focus ring and clamps a long name to two lines with the full name in the title (D9/D10)', async ({ page }) => {
    const long = 'VeryLongJobTypeNameThatKeepsGoing'.repeat(3)
    await page.setViewportSize({ width: 375, height: 812 })
    await stubRows(page, 3, (job) => { job.type = long; job.lastError = 'dial tcp 10.0.0.12:5432: connect: connection refused while flushing the batch of invoice notifications '.repeat(4) })
    await open(page, '/#/jobs?status=failed')
    const card = page.locator('.jobs-cards .card').first()
    const link = card.locator('a.job-link')
    await expect(link).toHaveAttribute('title', long)
    const h = (await link.boundingBox())!.height
    expect(h).toBeLessThanOrEqual(2 * 22 + 2)
    expect(await link.evaluate((el) => el.scrollWidth <= el.clientWidth + 1)).toBe(true)
    const peek = card.locator('.error-peek-toggle')
    expect((await peek.boundingBox())!.height).toBeLessThanOrEqual(2 * 19 + 2)
    await peek.click()
    await expect(card.locator('.error-peek pre')).toContainText('connection refused while flushing')
    await page.locator('h1').click()
    await page.keyboard.press('Tab')
    for (let i = 0; i < 30; i++) {
      if (await card.evaluate((el) => el.matches(':has(:focus-visible)'))) break
      await page.keyboard.press('Tab')
    }
    await expect(card).toHaveCSS('outline-style', 'solid')
  })

  test('a toast at 375 never covers the status strip (D7)', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 812 })
    await page.route('**/BulkDeleteJobs', (r) => r.fulfill({ status: 500, contentType: 'application/json', body: '{"code":"internal","message":"bulk exploded"}' }))
    await open(page, '/#/jobs?status=pending')
    await page.locator('.jobs-cards .card').first().locator('input[type="checkbox"]').check()
    await page.locator('.bulk-delete').click()
    await page.getByRole('dialog').getByRole('textbox').fill('1')
    await page.getByRole('dialog').getByRole('button', { name: 'Delete 1' }).click()
    const toast = page.locator('.toast-err').first()
    await expect(toast).toBeVisible()
    const t = (await toast.boundingBox())!
    const strip = (await page.getByTestId('shell-status').boundingBox())!
    const overlap = t.y < strip.y + strip.height && t.y + t.height > strip.y
    expect(overlap).toBe(false)
  })
})

// ---- Round 2 (C1-C3, D1-D14) ---------------------------------------------------------------

test.describe('Jobs: one rule owns the default (C1, C2, D2)', () => {
  test('Clear filters writes all=1 and a reload keeps showing everything (C1)', async ({ page }) => {
    await open(page, '/#/jobs?status=failed&queue=default')
    await page.getByRole('button', { name: 'Clear filters', exact: true }).click()
    await expect(page).toHaveURL(/#\/jobs\?all=1$/)
    await expect(page.getByTestId('all-crumb')).toHaveText('Showing all jobs')
    await page.goto('about:blank')
    await page.goto('/#/jobs?all=1')
    await page.waitForSelector('.jobs-table')
    await expect(page).toHaveURL(/#\/jobs\?all=1$/)
    await expect(page.getByTestId('default-note')).toHaveCount(0)
    expect(new Set(await badges(page).allTextContents()).size).toBeGreaterThan(1)
  })

  test('the nav link to Jobs, clicked while on a filtered list, re-applies Needs attention and says so (C2)', async ({ page }) => {
    await open(page, '/#/jobs?status=running')
    await expect(page.getByTestId('default-note')).toHaveCount(0)
    await page.getByRole('link', { name: /^Jobs/ }).first().click()
    await expect(page).toHaveURL(/#\/jobs\?status=attention$/)
    await expect(select(page)).toHaveValue('attention')
    await expect(page.getByTestId('default-note')).toContainText('Opened on Needs attention because jobs have failed')
    await expectAllBadges(page, /^(failed|Dead-lettered)$/)
  })

  test('with nothing failed the same click lands on all=1 and the note says nothing failed (C2)', async ({ page }) => {
    await page.route('**/GetStats', async (route) => {
      const res = await route.fetch()
      const body = await res.json()
      body.totalFailed = '0'
      for (const q of body.queues ?? []) q.failed = '0'
      await route.fulfill({ response: res, json: body })
    })
    await open(page, '/#/jobs?status=running')
    await page.getByRole('link', { name: /^Jobs/ }).first().click()
    await expect(page).toHaveURL(/#\/jobs\?all=1$/)
    await expect(page.getByTestId('default-note')).toContainText('Showing all jobs: nothing has failed')
    await expect(page.getByTestId('default-note')).not.toContainText('Needs attention')
  })

  test('the notice is dismissible and its chip is the escape to All (D2)', async ({ page }) => {
    await page.goto('/#/jobs')
    const note = page.getByTestId('default-note')
    await expect(note).toBeVisible()
    await note.getByRole('button', { name: 'Dismiss this notice' }).click()
    await expect(note).toHaveCount(0)
    await expect(select(page)).toHaveValue('attention')

    await page.goto('about:blank')
    await page.goto('/#/jobs')
    await expect(note).toBeVisible()
    await note.getByRole('button', { name: 'Show all jobs' }).click()
    await expect(page).toHaveURL(/#\/jobs\?all=1$/)
    await expect(note).toHaveCount(0)
    await expect(page.getByTestId('all-crumb')).toBeVisible()
  })
})

test.describe('Jobs: round 2 layout and content', () => {
  test('ids that share a prefix stay distinguishable and the card copy button is always there (D8)', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 812 })
    await stubRows(page, 6)
    await open(page, '/#/jobs?all=1')
    const labels = await page.locator('.jobs-cards .card .id').allTextContents()
    expect(new Set(labels).size).toBe(labels.length)
    expect(labels[0]).toMatch(/^0000….{4}$/)
    await expect(page.locator('.jobs-cards .card').first().locator('.copy-button')).toBeVisible()
  })

  test('an empty result has no pager (D10)', async ({ page }) => {
    await open(page, '/#/jobs?all=1&q=zzz-no-such-job')
    await expect(page.getByText('No jobs match these filters')).toBeVisible()
    await expect(page.getByText(/Showing \d+-\d+ of/)).toHaveCount(0)
    await expect(page.getByText(/Page \d+ of/)).toHaveCount(0)
    await expect(page.getByRole('button', { name: 'Previous' })).toHaveCount(0)
    await expect(page.getByRole('button', { name: 'Next' })).toHaveCount(0)
  })

  test('the Views menu fits the screen at 375, with its Save button, and the trigger counts saved views (D13, D12)', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 812 })
    await open(page, '/#/jobs?all=1')
    await page.getByRole('button', { name: /^Views/ }).click()
    const panel = page.getByRole('group', { name: 'Saved views' })
    const box = (await panel.boundingBox())!
    expect(box.x).toBeGreaterThanOrEqual(0)
    expect(box.x + box.width).toBeLessThanOrEqual(375)
    await page.getByLabel('Name for the saved view').fill('Mine')
    const save = page.getByRole('button', { name: 'Save', exact: true })
    const sb = (await save.boundingBox())!
    expect(sb.x + sb.width).toBeLessThanOrEqual(375)
    expect(sb.height).toBeGreaterThanOrEqual(44)
    await save.click()
    await expect(page.getByRole('button', { name: /^Views/ }).locator('.ctl-badge')).toHaveText('1')
  })

  test('phone targets are 44px in both dimensions: presets, groups, cards, chips, Views, Filters, range (D7)', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 812 })
    await open(page, '/#/jobs?status=failed&until=10m')
    await page.getByRole('button', { name: /^Filters/ }).click()
    const targets = [
      '[data-testid="presets"] .preset',
      '[data-testid="failure-summary"] .group',
      '.jobs-cards .card label.hit',
      '.jobs-cards .card .overflow-trigger',
      '.jobs-cards .card .btn',
      '.filter-chip',
      '.views-trigger',
      '.filters-toggle',
      '.range .seg',
      '.btn-clear',
    ]
    for (const sel of targets) {
      const all = await page.locator(sel).all()
      expect(all.length, sel).toBeGreaterThan(0)
      for (const el of all) {
        const b = (await el.boundingBox())!
        expect(Math.min(b.width, b.height), sel).toBeGreaterThanOrEqual(43.5)
      }
    }
  })

  test('the default notice dismiss is a 44px target at 375 (D7)', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 812 })
    await page.goto('/#/jobs')
    const dismiss = page.getByRole('button', { name: 'Dismiss this notice' })
    const b = (await dismiss.boundingBox())!
    expect(Math.min(b.width, b.height)).toBeGreaterThanOrEqual(43.5)
  })
})

test.describe('Jobs: keyboard focus is never hidden by the bulk bar (WCAG 2.4.11)', () => {
  async function overlaps(page: Page): Promise<boolean> {
    return page.evaluate(() => {
      const bar = document.querySelector('[data-testid="bulk-bar"]')!.getBoundingClientRect()
      const el = document.activeElement as HTMLElement
      const r = el.getBoundingClientRect()
      return !(r.bottom <= bar.top || r.top >= bar.bottom)
    })
  }

  for (const [name, size] of [['1280', { width: 1280, height: 800 }], ['375', { width: 375, height: 812 }]] as const) {
    test(`j/k and Tab on a 60-row list keep the focused control clear of the bar at ${name}`, async ({ page }) => {
      await page.setViewportSize(size)
      await stubRows(page, 60)
      await open(page, '/#/jobs?all=1')
      const first = page.locator(size.width > 639 ? '.jobs-table tbody tr.job-row' : '.jobs-cards .card-item').first()
      await first.locator('input[type="checkbox"]').check()
      await page.locator('h1').click()
      for (let i = 0; i < 45; i++) {
        await page.keyboard.press('j')
        if (i % 4 === 0) expect(await overlaps(page), `j #${i}`).toBe(false)
      }
      for (let i = 0; i < 12; i++) {
        await page.keyboard.press('Tab')
        expect(await overlaps(page), `Tab #${i}`).toBe(false)
      }
      for (let i = 0; i < 30; i++) {
        await page.keyboard.press('k')
        if (i % 5 === 0) expect(await overlaps(page), `k #${i}`).toBe(false)
      }
      await page.screenshot({ path: test.info().outputPath(`focus-under-bar-${name}.png`) })
    })
  }

  test('the page reserves room for the bar from its measured height, not a fixed number (C3)', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 812 })
    await open(page, '/#/jobs?status=pending')
    await page.locator('.jobs-cards .card').first().locator('input[type="checkbox"]').check()
    const bar = page.getByTestId('bulk-bar')
    const h = (await bar.boundingBox())!.height
    const reserved = await page.evaluate(() => parseFloat(getComputedStyle(document.documentElement).getPropertyValue('--bulk-bar-h')))
    expect(Math.abs(reserved - h)).toBeLessThan(1.5)
    const padding = await page.locator('.jobs-page').evaluate((el) => parseFloat(getComputedStyle(el).paddingBottom))
    expect(padding).toBeGreaterThanOrEqual(h + 56)
    // And the last card's actions are reachable above the bar.
    await page.evaluate(() => window.scrollTo(0, document.body.scrollHeight))
    const last = (await page.locator('.jobs-cards .card').last().boundingBox())!
    const barBox = (await bar.boundingBox())!
    expect(last.y + last.height).toBeLessThanOrEqual(barBox.y + 0.5)
    await page.getByRole('button', { name: 'Clear selection' }).click()
    const gone = await page.evaluate(() => getComputedStyle(document.documentElement).getPropertyValue('--bulk-bar-h'))
    expect(gone.trim()).toBe('')
  })
})

test.describe('Jobs: the delete confirm (D1, D11, one-way door)', () => {
  test('running jobs are excluded by default and need an explicit second opt-in', async ({ page }) => {
    let sent: string[] = []
    await page.route('**/BulkDeleteJobs', async (route) => {
      sent = JSON.parse(route.request().postData() ?? '{}').ids
      await route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ count: sent.length }) })
    })
    await open(page, '/#/jobs?status=running')
    const ids = await rows(page).evaluateAll((els) => els.slice(0, 2).map((e) => (e as HTMLElement).dataset.jobId!))
    await rows(page).nth(0).locator('input[type="checkbox"]').check()
    await rows(page).nth(1).locator('input[type="checkbox"]').check()
    await page.locator('.bulk-delete').click()
    const dialog = page.getByRole('dialog')
    // Nothing to delete: no typed field, no red button; the sentence, the opt-in and Cancel.
    await expect(dialog.getByRole('heading')).toHaveText('Nothing to delete')
    await expect(dialog).toContainText('All 2 selected jobs are running; nothing to delete.')
    await expect(dialog.getByRole('textbox')).toHaveCount(0)
    await expect(dialog.locator('.confirm-go')).toHaveCount(0)
    await expect(dialog.getByRole('button')).toHaveCount(1) // Cancel
    await page.screenshot({ path: test.info().outputPath('delete-confirm-running-excluded.png') })

    await dialog.getByLabel(/Also delete 2 running \(their workers may still be mid-run\)/).check()
    await expect(dialog.getByRole('heading')).toContainText('Delete 2 running jobs permanently')
    const confirm = dialog.locator('.confirm-go')
    await expect(confirm).toBeDisabled()
    await dialog.getByRole('textbox').fill('2')
    await expect(confirm).toBeEnabled()
    await page.screenshot({ path: test.info().outputPath('delete-confirm-running-optin.png') })
    await confirm.click()
    await expect(page.getByTestId('bulk-result')).toContainText('2 deleted')
    expect(sent.sort()).toEqual(ids.sort())
  })

  test('without the opt-in the running jobs never reach the request', async ({ page }) => {
    let sent: string[] | null = null
    await page.route('**/BulkDeleteJobs', async (route) => {
      sent = JSON.parse(route.request().postData() ?? '{}').ids
      await route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ count: sent!.length }) })
    })
    await open(page, '/#/jobs?all=1')
    // Rows in default order: running and pending are among the first twenty.
    const picks = await rows(page).evaluateAll((els) => els.map((e, i) => ({ i, id: (e as HTMLElement).dataset.jobId!, s: e.querySelector('.status')?.textContent ?? '' })))
    const running = picks.find((p) => p.s === 'running')!
    const pending = picks.find((p) => p.s === 'pending')!
    await rows(page).nth(running.i).locator('input[type="checkbox"]').check()
    await rows(page).nth(pending.i).locator('input[type="checkbox"]').check()
    await page.locator('.bulk-delete').click()
    const dialog = page.getByRole('dialog')
    await expect(page.getByTestId('active-excluded')).toContainText('1 running job is excluded.')
    await expect(dialog.getByRole('heading')).toContainText('Delete 1 pending job permanently')
    await dialog.getByRole('textbox').fill('1')
    await dialog.locator('.confirm-go').click()
    await expect(page.getByTestId('bulk-result')).toBeVisible()
    expect(sent).toEqual([pending.id])
  })

  test('a mixed selection has a short title; the breakdown is in the bullets, not repeated (D1)', async ({ page }) => {
    await open(page, '/#/jobs?all=1')
    await page.getByLabel('Select all jobs on this page').check()
    await page.locator('.bulk-delete').click()
    const dialog = page.getByRole('dialog')
    await expect(dialog.getByRole('heading')).toHaveText(/^Delete \d+ jobs permanently$/)
    await expect(page.getByTestId('delete-scope')).toContainText(/\d+ \w[\w-]*, /)
  })

  test('the confirm button is solid danger with 4.5:1 text when armed, and visibly different when not (D11)', async ({ page }) => {
    for (const theme of ['light', 'dark']) {
      await open(page, '/#/jobs?status=pending')
      await page.evaluate((t) => document.documentElement.setAttribute('data-theme', t), theme)
      await rows(page).first().locator('input[type="checkbox"]').check()
      await page.locator('.bulk-delete').click()
      const confirm = page.getByRole('dialog').locator('.confirm-go')
      await expect(confirm).toBeDisabled()
      const off = await confirm.evaluate((el) => ({ bg: getComputedStyle(el).backgroundColor, op: getComputedStyle(el).opacity }))
      await page.getByRole('dialog').getByRole('textbox').fill('1')
      await expect(confirm).toBeEnabled()
      // The fill transitions over ~90ms; measure the settled colour, not a frame of it.
      await expect(confirm).not.toHaveCSS('background-color', off.bg)
      // The assertion above can see a frame mid-transition: poll until the button has no running transition, then read
      // the settled colour (a state the page exposes, not a duration).
      await expect.poll(() => confirm.evaluate((el) => el.getAnimations().length)).toBe(0)
      const on = await confirm.evaluate((el) => ({ bg: getComputedStyle(el).backgroundColor, op: getComputedStyle(el).opacity }))
      expect(on.bg).not.toBe(off.bg)
      expect(on.op).toBe('1')
      expect(Number(off.op)).toBeLessThan(1)
      expect(await contrast(confirm)).toBeGreaterThanOrEqual(4.5)
      await page.screenshot({ path: test.info().outputPath(`confirm-armed-${theme}.png`) })
      await page.keyboard.press('Escape')
    }
  })

  test('while the call runs the confirm shows progress and cannot be pressed twice', async ({ page }) => {
    let calls = 0
    await page.route('**/BulkDeleteJobs', async (route) => {
      calls++
      await new Promise((r) => setTimeout(r, 900))
      await route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ count: 1 }) })
    })
    await open(page, '/#/jobs?status=pending')
    await rows(page).first().locator('input[type="checkbox"]').check()
    await page.locator('.bulk-delete').click()
    const dialog = page.getByRole('dialog')
    await dialog.getByRole('textbox').fill('1')
    const confirm = dialog.locator('.confirm-go')
    await confirm.click()
    await expect(confirm).toHaveText('Working…')
    await expect(confirm).toBeDisabled()
    await expect(dialog.getByRole('button', { name: 'Cancel' })).toBeDisabled()
    await expect(dialog).toBeVisible()
    // Escape must not close it under the running call, and Tab has nowhere to go: focus stays on the dialog.
    await page.keyboard.press('Escape')
    await expect(dialog).toBeVisible()
    await page.keyboard.press('Tab')
    await expect(dialog).toBeFocused()
    await expect(dialog).toHaveCount(0, { timeout: 5000 })
    expect(calls).toBe(1)
    await expect(page.getByTestId('bulk-result')).toContainText('Result of: Delete 1 selected job')
  })
})


// ---- Final round -------------------------------------------------------------------------

test.describe('Jobs: final round (title rule, wording, single control, 375 padding)', () => {
  async function pickRows(page: Page, wanted: string[]) {
    const picks = await rows(page).evaluateAll((els) => els.map((e, i) => ({ i, s: e.querySelector('.status')?.textContent ?? '' })))
    for (const status of wanted) {
      const hit = picks.find((p) => p.s === status)
      expect(hit, `a ${status} row on the page`).toBeDefined()
      await rows(page).nth(hit!.i).locator('input[type="checkbox"]').check()
    }
  }

  test('two statuses are named in the title and not repeated in the bullets; three or more give a short title (rule 3)', async ({ page }) => {
    await open(page, '/#/jobs?all=1')
    await pickRows(page, ['pending', 'Dead-lettered'])
    await page.locator('.bulk-delete').click()
    const dialog = page.getByRole('dialog')
    await expect(dialog.getByRole('heading')).toHaveText('Delete 2 jobs (1 pending, 1 dead-lettered) permanently')
    await expect(page.getByTestId('delete-scope')).not.toContainText('pending')
    await expect(page.getByTestId('delete-scope')).not.toContainText('dead-lettered')
    await page.keyboard.press('Escape')
    await pickRows(page, ['failed'])
    await page.locator('.bulk-delete').click()
    await expect(dialog.getByRole('heading')).toHaveText('Delete 3 jobs permanently')
    await expect(page.getByTestId('delete-scope')).toContainText('1 pending, 1 dead-lettered, 1 failed')
  })

  test('wording splits running (mid-run) from paused/waiting/retrying, and the title stays within two lines at 1280 (N1, N2)', async ({ page }) => {
    await page.setViewportSize({ width: 1280, height: 800 })
    await open(page, '/#/jobs?all=1')
    await pickRows(page, ['pending', 'running', 'paused', 'Dead-lettered'])
    await page.locator('.bulk-delete').click()
    const dialog = page.getByRole('dialog')
    const optin = dialog.getByLabel('Also delete 1 running (their workers may still be mid-run) and 1 paused, waiting or retrying')
    await expect(optin).toBeVisible()
    await expect(page.getByTestId('active-excluded')).toContainText('1 running, 1 paused jobs are excluded.')
    await optin.check()
    const h = (await dialog.getByRole('heading').boundingBox())!.height
    expect(h).toBeLessThan(2 * 26)
    await page.screenshot({ path: test.info().outputPath('delete-confirm-optin-ticked.png') })
  })

  test('a quiet default view has one control for the default, not a stack of chips (N3)', async ({ page }) => {
    await page.goto('/#/jobs')
    await expect(page.getByTestId('default-note')).toBeVisible()
    await expect(page.getByTestId('default-note').getByRole('button')).toHaveCount(2) // Show all jobs, Dismiss
    await expect(page.getByRole('button', { name: /Needs attention, remove/ })).toHaveCount(0)
    await page.setViewportSize({ width: 375, height: 812 })
    await page.goto('about:blank')
    await page.goto('/#/jobs')
    await expect(page.getByTestId('default-note')).toBeVisible()
    await expect(page.locator('.filter-chip')).toHaveCount(0)
    // Once the reader changes the status the chip returns: it is then their filter, not the default.
    await page.getByRole('button', { name: /^Filters/ }).click()
    await select(page).selectOption('failed')
    await expect(page.getByRole('button', { name: 'Remove filter status: Failed' })).toBeVisible()
  })

  test('"Showing all jobs" is not claimed next to a search or filter (rule 7)', async ({ page }) => {
    await open(page, '/#/jobs?all=1&q=Send')
    await expect(page.getByTestId('all-crumb')).toHaveCount(0)
    await open(page, '/#/jobs?all=1')
    await expect(page.getByTestId('all-crumb')).toBeVisible()
  })

  test('the age rule is stated once, in the Age column header tooltip (rule 4)', async ({ page }) => {
    await open(page, '/#/jobs?all=1')
    // I6: the popover and its stranded "i" button are gone; the one statement is the header's tooltip.
    await expect(page.getByTestId('info-pop')).toHaveCount(0)
    const title = await page.getByRole('columnheader', { name: /^Age/ }).getAttribute('title')
    expect(title).toContain('Running for over 30 minutes: may be stuck')
    expect(title).toContain('Pending for over 2 minutes is amber')
  })

  test('at 375 the opt-in is a 44px target and the end of a 60-row list clears the bar (rule 8)', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 812 })
    await stubRows(page, 60, (job, i) => { job.status = i === 0 ? 'running' : 'pending' })
    await open(page, '/#/jobs?all=1')
    await page.locator('.jobs-cards .card').first().locator('input[type="checkbox"]').check()
    await page.evaluate(() => window.scrollTo(0, document.body.scrollHeight))
    const bar = (await page.getByTestId('bulk-bar').boundingBox())!
    const last = (await page.locator('.jobs-cards .card').last().boundingBox())!
    expect(last.y + last.height).toBeLessThanOrEqual(bar.y + 0.5)
    await page.screenshot({ path: test.info().outputPath('bar-scrolled-to-end-375.png') })

    await page.locator('.bulk-delete').click()
    const label = page.getByRole('dialog').locator('label.optin')
    const b = (await label.boundingBox())!
    expect(Math.min(b.width, b.height)).toBeGreaterThanOrEqual(43.5)
  })
})
