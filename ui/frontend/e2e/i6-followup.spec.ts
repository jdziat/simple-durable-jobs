import { expect, test, type Locator, type Page } from '@playwright/test'
import { noLiveStream, rewriteRpc } from './helpers/rpc'
import { JOBS } from './helpers/seed-data'

// I6 follow-up (holistic gates): Open work that adds up, one lifetime word, a short fixed chrome at 375, the Jobs
// filter wall, a finished Scheduled page, one order on the job page, a readable frozen notice and a waterfall label
// that never sits under the fan-out spine. Read-only against the shared seed; every special state is stubbed per page.

type Box = { x: number; y: number; r: number; b: number; w: number; h: number }
async function box(l: Locator): Promise<Box> {
  return l.evaluate((el) => {
    const r = el.getBoundingClientRect()
    return { x: r.left, y: r.top, r: r.right, b: r.bottom, w: r.width, h: r.height }
  })
}

/** A design token as the browser computes it, so no test pins a literal colour. */
async function token(page: Page, name: string, prop: 'color' | 'backgroundColor' = 'color') {
  return page.evaluate(([n, p]) => {
    const probe = document.createElement('i')
    probe.style[p as 'color'] = `var(${n})`
    document.body.append(probe)
    const value = getComputedStyle(probe)[p as 'color']
    probe.remove()
    return value
  }, [name, prop] as const)
}

// ---------------------------------------------------------------------------------------------------------
// 1. Open work adds up on sight; paused jobs are shown separately.
// ---------------------------------------------------------------------------------------------------------

/** Pending 6 + running 5 = 11 open; 2 paused jobs on their own (1 per queue); nothing retrying or waiting. */
async function pinCounts(page: Page) {
  const queues = (q: any[]) => q.map((x) => (x.name === 'default'
    ? { ...x, pending: '4', running: '4', paused: '1', retrying: '0', waiting: '0', isPaused: false }
    : { ...x, pending: '2', running: '1', paused: '1', retrying: '0', waiting: '0', isPaused: false }))
  await rewriteRpc(page, 'GetStats', (m) => {
    m.totalPending = '6'
    m.totalRunning = '5'
    m.totalPaused = '2'
    m.totalRetrying = '0'
    m.totalWaiting = '0'
    m.queues = queues(m.queues)
  })
  await rewriteRpc(page, 'ListQueues', (m) => { m.queues = queues(m.queues) })
}

const statCell = (page: Page, label: string) => page.locator('.stats-grid .stat-cell', { hasText: label }).locator('.stat-value')

test.describe('1: Open work reconciles, on the Dashboard and on Queues', () => {
  test('Dashboard: Open work is the census Pending + Running (+ retrying + waiting), and Paused jobs are their own cell', async ({ page }) => {
    await pinCounts(page)
    await page.goto('/#/')
    await expect(page.locator('.verdict')).toBeVisible()
    const open = Number(await page.locator('.ops-cell[data-cell="backlog"] strong').innerText())
    const cell = async (l: string) => Number((await statCell(page, l).innerText()).replace(/,/g, ''))
    expect(open).toBe(11)
    expect(open).toBe((await cell('Pending')) + (await cell('Running')) + (await cell('Retrying')) + (await cell('Waiting')))
    expect(await cell('Paused jobs')).toBe(2)
    // the figure says what it is made of, and where paused jobs went
    const title = await page.locator('.ops-cell[data-cell="backlog"]').getAttribute('title')
    expect(title).toContain('pending + running + retrying + waiting')
    expect(title).not.toContain('+ paused')
    expect(title).toContain('Paused jobs are counted separately')
  })

  test('Top queues: each row\'s Open work is its own parts (its tooltip adds them up)', async ({ page }) => {
    await pinCounts(page)
    await page.goto('/#/')
    const rows = page.locator('.top-queues tbody tr')
    await expect(rows).toHaveCount(2)
    const fromRows = await rows.evaluateAll((trs) => trs.map((r) => ({ name: r.querySelector('a')!.textContent!.trim(), open: Number(r.querySelector('td.num')!.textContent!.replace(/,/g, '')), parts: r.querySelector('td.num')!.getAttribute('title')! })))
    expect(fromRows.find((r) => r.name === 'default')).toMatchObject({ open: 8, parts: '4 pending + 4 running + 0 retrying + 0 waiting' })
    expect(fromRows.find((r) => r.name === 'emails')).toMatchObject({ open: 3, parts: '2 pending + 1 running + 0 retrying + 0 waiting' })
    expect(fromRows.reduce((n, r) => n + r.open, 0)).toBe(11)
  })

  test('Queues: Open work = Pending + Running in every row, Paused jobs is a column, the footer agrees', async ({ page }) => {
    await pinCounts(page)
    await page.goto('/#/queues')
    await expect(page.locator('.queues-table thead th', { hasText: 'Paused jobs' })).toBeVisible()
    const rows = await page.locator('.queues-table tbody tr').evaluateAll((trs) => trs.map((r) => {
      const n = (c: string) => Number(r.querySelector(`[data-col="${c}"]`)!.textContent!.replace(/,/g, ''))
      return { open: n('backlog'), pending: n('pending'), running: n('running'), paused: n('paused') }
    }))
    expect(rows).toHaveLength(2)
    for (const r of rows) expect(r.open).toBe(r.pending + r.running)
    expect(rows.map((r) => r.paused)).toEqual([1, 1])
    const footer = page.locator('.totals-footer')
    await expect(footer).toContainText('11 open work')
    await expect(footer).toContainText('2 paused jobs')
    await expect(footer.locator('span[title^="Paused jobs:"]')).toHaveCount(1)
  })

  test('a paused queue is "backlog growing" only when it holds open work; paused JOBS alone do not make it so', async ({ page }) => {
    await rewriteRpc(page, 'ListQueues', (m) => {
      m.queues = m.queues.map((q: any) => (q.name === 'default'
        ? { ...q, isPaused: true, pending: '0', running: '0', retrying: '0', waiting: '0', paused: '3' }
        : { ...q, isPaused: true, pending: '2', paused: '0' }))
    })
    await page.goto('/#/queues')
    const row = (n: string) => page.locator('.queues-table tbody tr', { has: page.locator('.queue-link', { hasText: new RegExp(`^${n}$`) }) })
    await expect(row('default').getByText('Queue paused')).toBeVisible()
    await expect(row('default').locator('.growing')).toHaveCount(0)
    await expect(row('emails').locator('.growing')).toHaveText('backlog growing')
  })
})

// ---------------------------------------------------------------------------------------------------------
// 2. One lifetime word.
// ---------------------------------------------------------------------------------------------------------

test.describe('2: the failure rate says "lifetime" everywhere', () => {
  test('1280: the chip reads "N% lifetime fail rate", the card and the Queues column say lifetime too', async ({ page }) => {
    await page.setViewportSize({ width: 1280, height: 800 })
    await page.goto('/#/')
    await expect(page.getByTestId('shell-status').locator('[data-chip="failure-rate"] .chip-long')).toHaveText(/^\d+\.\d+% lifetime fail rate$/)
    await expect(page.locator('.ops-cell[data-cell="failure-rate"] .ops-label')).toContainText('lifetime')
    await page.goto('/#/queues')
    await expect(page.locator('.queues-table thead th', { hasText: 'Fail rate · lifetime' })).toBeVisible()
  })

  test('700: the wrapped short form is "N% lifetime"', async ({ page }) => {
    await page.setViewportSize({ width: 700, height: 800 })
    await page.goto('/#/')
    await expect(page.getByTestId('shell-status').locator('[data-chip="failure-rate"] .chip-short')).toHaveText(/^\d+\.\d+% lifetime$/)
  })

  test('375: the details list the chip as "N% lifetime"', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 812 })
    await page.goto('/#/')
    await page.getByTestId('shell-summary').click()
    await expect(page.getByTestId('shell-details').locator('[data-chip="failure-rate"]')).toHaveText(/^\s*\d+\.\d+% lifetime\s*$/)
  })
})

// ---------------------------------------------------------------------------------------------------------
// 3. 375 chrome: one row, the Live control is a 44px dot, several chips are one summary.
// ---------------------------------------------------------------------------------------------------------

test.describe('3: the fixed chrome at 375 is short', () => {
  test.use({ viewport: { width: 375, height: 812 } })

  test('top bar + bottom tab bar are <= 150px (bounding boxes), the bar is one row', async ({ page }) => {
    await page.goto('/#/')
    await expect(page.getByTestId('shell-status')).toBeVisible()
    const top = await box(page.locator('header.ticker'))
    const nav = await box(page.locator('.nav-rail'))
    expect(top.h + nav.h).toBeLessThanOrEqual(150)
    // one row: every control sits within the bar's single line
    const items = await page.evaluate(() => Array.from(document.querySelectorAll('header.ticker .app-identity, header.ticker .heartbeat, header.ticker .shell-status > *, header.ticker .live-toggle, header.ticker .theme-toggle')).map((e) => { const r = e.getBoundingClientRect(); return [Math.round(r.top), Math.round(r.bottom)] }))
    const bar = await box(page.locator('header.ticker'))
    for (const [t, b] of items) {
      expect(t).toBeGreaterThanOrEqual(bar.y - 1)
      expect(b).toBeLessThanOrEqual(bar.b + 1)
    }
    expect(top.h).toBeLessThanOrEqual(60)
  })

  test('the Live control is an icon + dot button of at least 44px whose name keeps the state word', async ({ page }) => {
    await page.goto('/#/')
    const live = page.getByTestId('live-toggle')
    await expect(live).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    const b = await box(live)
    expect(b.w).toBeGreaterThanOrEqual(44)
    expect(b.h).toBeGreaterThanOrEqual(44)
    await expect(live.locator('.live-word')).toBeHidden()
    await expect(live).toHaveAccessibleName(/^Live\. Pause live updates$/)
    await live.click()
    await expect(live).toHaveAccessibleName(/^Lists paused\. Resume live updates$/)
    expect((await box(live)).w).toBeGreaterThanOrEqual(44)
  })

  test('several chips are ONE summary with words ("7 failed +2") that opens the details, each a 44px link; Escape closes it', async ({ page }) => {
    await page.goto('/#/')
    const summary = page.getByTestId('shell-summary')
    await expect(summary).toBeVisible()
    await expect(summary).toContainText(/\d+ failed/)
    await expect(summary).toContainText(/\+\d/)
    await expect(summary).toHaveAttribute('aria-expanded', 'false')
    expect((await box(summary)).h).toBeGreaterThanOrEqual(44)
    // the chips are not also drawn in the bar
    await expect(page.locator('header.ticker > .shell-status a.chip')).toHaveCount(0)
    await summary.click()
    await expect(summary).toHaveAttribute('aria-expanded', 'true')
    const details = page.getByTestId('shell-details')
    await expect(details).toBeVisible()
    const links = details.locator('a.chip')
    expect(await links.count()).toBeGreaterThanOrEqual(2)
    for (const l of await links.all()) {
      const b = await box(l)
      expect(b.h).toBeGreaterThanOrEqual(44)
      expect(b.x).toBeGreaterThanOrEqual(0)
      expect(b.r).toBeLessThanOrEqual(375)
    }
    await page.keyboard.press('Escape')
    await expect(details).toHaveCount(0)
    await expect(summary).toBeFocused()
  })

  test('a single chip is not summarised', async ({ page }) => {
    // Nothing failed, so there is no failure-rate chip either: only the oldest-pending age (the seed's is hours old) remains.
    await rewriteRpc(page, 'GetStats', (m) => { m.totalFailed = '0'; m.queues = m.queues.map((q: any) => ({ ...q, failed: '0' })) })
    await page.goto('/#/')
    await expect(page.getByTestId('shell-status').locator('a.chip')).toHaveCount(1)
    await expect(page.getByTestId('shell-status').locator('[data-chip="oldest-pending"]')).toBeVisible()
    await expect(page.getByTestId('shell-summary')).toHaveCount(0)
  })
})

// ---------------------------------------------------------------------------------------------------------
// 4. 375 specifics.
// ---------------------------------------------------------------------------------------------------------

test.describe('4: 375 specifics', () => {
  test.use({ viewport: { width: 375, height: 812 } })

  test('Dashboard: the fifth verdict card spans both columns (no orphan on a third row)', async ({ page }) => {
    await page.goto('/#/')
    const cells = page.locator('.ops-cell')
    await expect(cells).toHaveCount(5)
    const boxes = await cells.evaluateAll((els) => els.map((e) => { const r = e.getBoundingClientRect(); return { x: r.left, y: r.top, w: r.width } }))
    // four cards in two rows of two, the fifth alone on the third and as wide as both columns
    expect(new Set(boxes.slice(0, 4).map((b) => Math.round(b.y))).size).toBe(2)
    expect(boxes[4].y).toBeGreaterThan(boxes[3].y)
    expect(boxes[4].w).toBeGreaterThan(boxes[0].w * 1.8)
    expect(Math.abs(boxes[4].x - boxes[0].x)).toBeLessThanOrEqual(1)
  })

  test('Jobs: no status chip repeats a pressed preset; a status no preset shows still has its chip', async ({ page }) => {
    await page.goto('/#/jobs?status=attention')
    await expect(page.getByRole('button', { name: /^Needs attention/ })).toHaveAttribute('aria-pressed', 'true')
    await expect(page.locator('.filter-chip', { hasText: /^status:/ })).toHaveCount(0)
    await page.goto('/#/jobs?status=failed')
    await expect(page.locator('.filter-chip', { hasText: 'status: Failed' })).toHaveCount(1)
  })

  test('Queues: the Mix key is not stranded at the right edge', async ({ page }) => {
    await page.goto('/#/queues')
    const key = page.locator('details.mix-key')
    await expect(key).toBeVisible()
    // On the name filter's row, right of it (not stranded alone on a row of its own at the edge).
    const input = await box(page.getByLabel('Filter queues by name'))
    const b = await box(key)
    expect(Math.abs((b.y + b.h / 2) - (input.y + input.h / 2))).toBeLessThanOrEqual(8)
  })
})

test('Queues at 1280: the Mix key lives in the Mix column header', async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 800 })
  await page.goto('/#/queues')
  const header = page.locator('.queues-table thead th', { hasText: 'Mix' })
  await expect(header.locator('details.mix-key')).toHaveCount(1)
  await expect(page.locator('.filters details.mix-key')).toHaveCount(0)
  await header.locator('summary').click()
  const list = header.locator('details.mix-key ul')
  await expect(list).toBeVisible()
  const lb = await box(list)
  const hb = await box(header)
  expect(lb.y).toBeGreaterThanOrEqual(hb.b - 1)
  await expect(list).toContainText('failed')
})

// ---------------------------------------------------------------------------------------------------------
// 5. Jobs at 1280: one row for presets + search + status + queue; More filters; no stranded controls.
// ---------------------------------------------------------------------------------------------------------

test.describe('5: Jobs filters at 1280', () => {
  test.use({ viewport: { width: 1280, height: 800 } })

  test('presets, search, status and queue share ONE row; the control block is short', async ({ page }) => {
    // Needs attention is a filter, so Clear filters is shown too: the WORST case for the row.
    await page.goto('/#/jobs?status=attention')
    await expect(page.locator('.jobs-table')).toBeVisible()
    await expect(page.getByRole('button', { name: 'Clear filters', exact: true })).toBeVisible()
    const row = await Promise.all([
      box(page.getByTestId('presets')),
      box(page.getByLabel('Search jobs by ID or arguments')),
      box(page.getByLabel('Filter by status')),
      box(page.getByLabel('Filter by queue')),
      box(page.getByRole('button', { name: /^More filters/ })),
      box(page.getByRole('button', { name: 'Clear filters', exact: true })),
    ])
    const mids = row.map((b) => b.y + b.h / 2)
    expect(Math.max(...mids) - Math.min(...mids)).toBeLessThanOrEqual(12)
    // from the top of the preset row to the top of the table: well under the old ~270px wall
    const table = await box(page.locator('.jobs-table'))
    expect(table.y - row[0].y).toBeLessThanOrEqual(190)
  })

  test('tenant, type, metadata and time range are behind "More filters", which opens and shows an active count', async ({ page }) => {
    await page.goto('/#/jobs?all=1')
    const more = page.getByRole('button', { name: /^More filters/ })
    await expect(more).toHaveAttribute('aria-expanded', 'false')
    for (const name of ['Filter by tenant', 'Filter by job type', 'Filter by metadata, key:value']) await expect(page.getByLabel(name)).toHaveCount(0)
    await expect(page.getByRole('group', { name: 'Time range' })).toHaveCount(0)
    await more.click()
    await expect(more).toHaveAttribute('aria-expanded', 'true')
    for (const name of ['Filter by tenant', 'Filter by job type', 'Filter by metadata, key:value']) await expect(page.getByLabel(name)).toBeVisible()
    await expect(page.getByRole('group', { name: 'Time range' })).toBeVisible()
  })

  test('an active secondary filter opens the panel by itself and the button counts them', async ({ page }) => {
    await page.goto('/#/jobs?all=1&tenant=acme&type=SendEmail&since=1h')
    const more = page.getByRole('button', { name: /^More filters/ })
    await expect(more).toHaveAttribute('aria-expanded', 'true')
    await expect(more.locator('.ctl-badge')).toHaveText('3')
    await expect(page.getByLabel('Filter by tenant')).toHaveValue('acme')
  })

  test('no stranded "i" button and no separate Shortcuts row: Shortcuts (?) is in the page header', async ({ page }) => {
    await page.goto('/#/jobs?all=1')
    await expect(page.locator('.info-btn')).toHaveCount(0)
    await expect(page.locator('.table-meta')).toHaveCount(0)
    const help = page.locator('.page-header').getByRole('button', { name: 'Keyboard shortcuts' })
    await expect(help).toBeVisible()
    await help.click()
    await expect(page.getByRole('dialog', { name: 'Keyboard shortcuts' })).toBeVisible()
  })

  test('the age rules are in the Age column header tooltip, with each status\'s thresholds', async ({ page }) => {
    await page.goto('/#/jobs?all=1')
    const title = await page.getByRole('columnheader', { name: /^Age/ }).getAttribute('title')
    expect(title).toMatch(/Pending: Pending for over 2 minutes is amber; over 10 minutes is red\./)
    expect(title).toMatch(/Running: Running for over 30 minutes/)
  })

  test('selected is one style, a tint with an inset edge, never the solid primary blue', async ({ page }) => {
    await page.goto('/#/jobs?all=1')
    await page.getByRole('button', { name: /^More filters/ }).click()
    const accent = await token(page, '--accent', 'backgroundColor')
    const all = page.getByTestId('presets').getByRole('button', { name: /^All/ })
    const anyTime = page.getByRole('group', { name: 'Time range' }).getByRole('button', { name: 'Any time' })
    for (const sel of [all, anyTime]) {
      await expect(sel).toHaveAttribute('aria-pressed', 'true')
      const css = await sel.evaluate((e) => { const c = getComputedStyle(e); return { bg: c.backgroundColor, shadow: c.boxShadow } })
      expect(css.bg).not.toBe(accent)
      expect(css.shadow).not.toBe('none')
    }
    // the two selected states share one look
    const look = (l: Locator) => l.evaluate((e) => { const c = getComputedStyle(e); return { bg: c.backgroundColor, shadow: c.boxShadow, weight: c.fontWeight } })
    expect(await look(all)).toEqual(await look(anyTime))
  })
})

// ---------------------------------------------------------------------------------------------------------
// 6. Scheduled.
// ---------------------------------------------------------------------------------------------------------

async function stubSchedules(page: Page, withLastRun: boolean) {
  await rewriteRpc(page, 'ListScheduledJobs', (m) => {
    const base = m.jobs[0]
    const ago = (ms: number) => new Date(Date.now() - ms).toISOString()
    m.jobs = [
      { ...base, name: 'cleanup', queue: 'maintenance', ...(withLastRun ? { lastRun: ago(120_000) } : {}) },
      { ...base, name: 'digest', schedule: '0 * * * *', queue: 'emails', overdue: true, missedFires: '3', expectedLastRun: ago(3 * 3600e3), ...(withLastRun ? { lastRun: ago(4 * 3600e3) } : {}) },
      { ...base, name: 'broken', schedule: '0 0 30 2 *', queue: 'maintenance', neverFires: true, nextRun: undefined },
    ]
  })
}

test.describe('6: Scheduled', () => {
  test('every health has its own glyph (a shape, not only a colour)', async ({ page }) => {
    await stubSchedules(page, true)
    await page.goto('/#/scheduled')
    const shapes = new Map<string, string>()
    for (const [name, health] of [['cleanup', 'ok'], ['digest', 'overdue'], ['broken', 'never']] as const) {
      const svg = page.locator('.scheduled-table tbody tr', { hasText: name }).locator(`.health-badge svg.glyph.health-${health}`)
      await expect(svg).toHaveCount(1)
      await expect(svg).toHaveAttribute('aria-hidden', 'true')
      shapes.set(health, await svg.innerHTML())
    }
    expect(new Set(shapes.values()).size).toBe(3)
  })

  test('each row links to the jobs of its type in its queue; there is no run-now button', async ({ page }) => {
    await page.goto('/#/scheduled')
    const link = page.locator('.scheduled-table tbody tr', { hasText: 'cleanup' }).getByRole('link', { name: 'View jobs for cleanup' })
    await expect(link).toHaveAttribute('href', '#/jobs?all=1&queue=maintenance&type=cleanup')
    await expect(page.getByRole('button', { name: /run now|run schedule|trigger/i })).toHaveCount(0)
    await link.click()
    await expect(page).toHaveURL(/#\/jobs\?all=1&queue=maintenance&type=cleanup/)
  })

  test('the Last run column is hidden when no schedule has a last run, and says "never run" (not a dash) beside one that has', async ({ page }) => {
    await page.goto('/#/scheduled')
    await expect(page.locator('.scheduled-table')).toBeVisible()
    await expect(page.locator('.scheduled-table thead th', { hasText: 'Last run' })).toHaveCount(0)
    await expect(page.getByText('never run')).toHaveCount(0)

    await stubSchedules(page, true)
    await page.reload()
    await expect(page.locator('.scheduled-table thead th', { hasText: 'Last run' })).toHaveCount(1)
    const never = page.locator('.scheduled-table tbody tr', { hasText: 'broken' })
    await expect(never.locator('.muted')).toHaveText('never run')
    await expect(never.locator('.muted')).not.toHaveText('—')
  })

  test('375: the card drops the Last run line when no schedule has fired, and keeps the View jobs link as a 44px target', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 812 })
    await page.goto('/#/scheduled')
    const card = page.locator('.cards .card').first()
    await expect(card.locator('dt')).toHaveText(['Queue', 'Next run'])
    expect((await box(card.getByRole('link', { name: /View jobs for/ }))).h).toBeGreaterThanOrEqual(44)
  })
})

// ---------------------------------------------------------------------------------------------------------
// 7. Job detail: one order, the pivot under the error, a zero is not a link.
// ---------------------------------------------------------------------------------------------------------

test.describe('7: job detail', () => {
  for (const [label, size] of [['1280', { width: 1280, height: 800 }], ['375', { width: 375, height: 812 }]] as const) {
    test(`at ${label}: error first, then the same-type pivot directly under it, then the timeline`, async ({ page }) => {
      await page.setViewportSize(size)
      await page.goto(`/#/jobs/${JOBS.FAILED_4}`)
      const error = await box(page.locator('.error-box'))
      const similar = await box(page.getByTestId('similar'))
      const timeline = await box(page.locator('.timestamps'))
      expect(error.y).toBeLessThan(similar.y)
      expect(similar.y).toBeLessThan(timeline.y)
      // directly under the card: nothing sits between the two
      expect(similar.y - error.b).toBeLessThanOrEqual(24)
      // and it is no longer in the Related card
      await expect(page.getByRole('region', { name: 'Related' }).getByText('Same type')).toHaveCount(0)
    })
  }

  test('a count of zero is plain words, not a link', async ({ page }) => {
    await rewriteRpc(page, 'ListJobs', (m) => { m.jobs = []; m.total = '0' }, (r) => r.limit === 1 && !!r.type)
    await page.goto(`/#/jobs/${JOBS.COMPLETED_1}`)
    const similar = page.getByTestId('similar')
    await expect(similar).toContainText(/^\s*Same type\s*No other failed \w+ jobs\s*$/)
    await expect(similar.getByRole('link')).toHaveCount(0)
  })

  test('a failed job that is the only one of its type: "No other", not "(1)"; two or more is a link with the count', async ({ page }) => {
    await rewriteRpc(page, 'ListJobs', (m) => { m.total = '1' }, (r) => r.limit === 1 && !!r.type)
    await page.goto(`/#/jobs/${JOBS.FAILED_4}`)
    await expect(page.getByTestId('similar')).toContainText('No other failed')
    await expect(page.getByTestId('similar').getByRole('link')).toHaveCount(0)

    const second = await page.context().newPage()
    await rewriteRpc(second, 'ListJobs', (m) => { m.total = '4' }, (r) => r.limit === 1 && !!r.type)
    await second.goto(`/#/jobs/${JOBS.FAILED_4}`)
    await expect(second.getByTestId('similar').getByRole('link')).toHaveText(/\(4\)$/)
    await second.close()
  })
})

// ---------------------------------------------------------------------------------------------------------
// 8. Frozen notice is readable.
// ---------------------------------------------------------------------------------------------------------

test('8: the frozen notice sentence is at least 12px and at least 4.5:1 on its fill, in both themes', async ({ page }) => {
  for (const theme of ['dark', 'light']) {
    await page.addInitScript((t) => { try { localStorage.setItem('blackbox-theme', t) } catch { /* storage blocked */ } }, theme)
    await page.goto('/#/')
    await page.evaluate((t) => document.documentElement.setAttribute('data-theme', t), theme)
    await page.getByTestId('live-toggle').click()
    const notice = page.getByTestId('frozen-notice')
    await expect(notice).toBeVisible()
    const r = await notice.evaluate((el) => {
      const detail = el.querySelector('.frozen-detail') as HTMLElement
      const cv = document.createElement('canvas'); cv.width = cv.height = 1
      const cx = cv.getContext('2d', { willReadFrequently: true })!
      const rgba = (c: string) => { cx.clearRect(0, 0, 1, 1); cx.fillStyle = '#000'; cx.fillStyle = c; cx.fillRect(0, 0, 1, 1); const d = cx.getImageData(0, 0, 1, 1).data; return [d[0], d[1], d[2], d[3] / 255] }
      const lum = (c: number[]) => { const f = (v: number) => { v /= 255; return v <= 0.03928 ? v / 12.92 : Math.pow((v + 0.055) / 1.055, 2.4) }; return 0.2126 * f(c[0]) + 0.7152 * f(c[1]) + 0.0722 * f(c[2]) }
      const page = rgba(getComputedStyle(document.body).backgroundColor)
      const fillTop = rgba(getComputedStyle(el).backgroundColor)
      const fill = [fillTop[0] * fillTop[3] + page[0] * (1 - fillTop[3]), fillTop[1] * fillTop[3] + page[1] * (1 - fillTop[3]), fillTop[2] * fillTop[3] + page[2] * (1 - fillTop[3]), 1]
      const fg = rgba(getComputedStyle(detail).color)
      const a = Math.max(lum(fg), lum(fill)); const b = Math.min(lum(fg), lum(fill))
      return { size: parseFloat(getComputedStyle(detail).fontSize), ratio: (a + 0.05) / (b + 0.05), text: detail.textContent }
    })
    expect(r.size, `${theme} font size`).toBeGreaterThanOrEqual(12)
    expect(r.ratio, `${theme} contrast`).toBeGreaterThanOrEqual(4.5)
    expect(r.text).toContain('not refreshing; the status bar still is.')
    await page.getByTestId('live-toggle').click()
  }
})

// ---------------------------------------------------------------------------------------------------------
// 9. The waterfall label never sits under the fan-out spine.
// ---------------------------------------------------------------------------------------------------------

test.describe('9: the "no start time" label does not collide with the spine', () => {
  for (const w of [1024, 1280, 1440]) {
    test(`at ${w}`, async ({ page }) => {
      await noLiveStream(page)
      await page.setViewportSize({ width: w, height: 900 })
      await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
      await expect(page.locator('.waterfall-chart [role=treeitem]').first()).toBeVisible()
      const label = page.locator('.no-start')
      await expect(label).toHaveCount(1)
      const collisions = await page.evaluate(() => {
        const out: string[] = []
        for (const t of Array.from(document.querySelectorAll('.no-start'))) {
          const lb = t.getBoundingClientRect()
          const row = t.closest('svg')!
          for (const line of Array.from(row.querySelectorAll('.connector-spine'))) {
            const r = line.getBoundingClientRect()
            // a vertical spine is a zero-width box; it collides when its x is inside the label's box
            if (r.height > 6 && r.left >= lb.left - 1 && r.left <= lb.right + 1) out.push(`spine x=${Math.round(r.left)} inside label ${Math.round(lb.left)}-${Math.round(lb.right)}`)
          }
        }
        return out
      })
      expect(collisions).toEqual([])
    })
  }
})

// ---------------------------------------------------------------------------------------------------------
// 11. Dashboard hierarchy.
// ---------------------------------------------------------------------------------------------------------

test('11: the verdict cards are Failed, Oldest pending, Fail rate (lifetime), Active workers, Open work', async ({ page }) => {
  await page.goto('/#/')
  await expect(page.locator('.verdict')).toBeVisible()
  expect(await page.locator('.ops-cell').evaluateAll((els) => els.map((e) => e.getAttribute('data-cell')))).toEqual(['failed', 'oldest-pending', 'failure-rate', 'workers', 'backlog'])
})

// ---------------------------------------------------------------------------------------------------------
// Final round: severity, one formula, Jobs 1280 polish, Queues 375, group status, the marker, cron, Key popover.
// ---------------------------------------------------------------------------------------------------------

async function rateStats(page: Page, failed: number, completed: number) {
  await rewriteRpc(page, 'GetStats', (m) => {
    m.totalFailed = String(failed)
    m.totalCompleted = String(completed)
    m.totalCancelled = '0'
    m.queues = m.queues.map((q: any, i: number) => ({ ...q, failed: i === 0 ? String(failed) : '0', completed: i === 0 ? String(completed) : '0', cancelled: '0' }))
  })
}

test.describe('severity: a failure rate wears its size', () => {
  test('the seed\'s 36.8% stays red: chip, Dashboard card and the Queues column all use the danger colour', async ({ page }) => {
    await page.setViewportSize({ width: 1280, height: 800 })
    await page.goto('/#/')
    const danger = await token(page, '--sig-danger')
    const chip = page.getByTestId('shell-status').locator('[data-chip="failure-rate"]')
    await expect(chip).toHaveClass(/danger/)
    await expect(page.locator('.ops-cell[data-cell="failure-rate"]')).toHaveAttribute('data-tone', 'danger')
    expect(await page.locator('.ops-cell[data-cell="failure-rate"] strong').evaluate((e) => getComputedStyle(e).color)).toBe(danger)
    await page.goto('/#/queues')
    const cell = page.locator('.queues-table tbody tr', { has: page.locator('.queue-link', { hasText: /^default$/ }) }).locator('td.rate')
    await expect(cell).toHaveAttribute('data-level', 'danger')
    expect(await cell.evaluate((e) => getComputedStyle(e).color)).toBe(danger)
  })

  test('0.05%: no header chip, the Dashboard card is neutral text (the figure stays), the failed COUNT chip stays red', async ({ page }) => {
    await page.setViewportSize({ width: 1280, height: 800 })
    await rateStats(page, 1, 1999)
    await page.goto('/#/')
    await expect(page.getByTestId('shell-status')).toBeVisible()
    await expect(page.getByTestId('shell-status').locator('[data-chip="failure-rate"]')).toHaveCount(0)
    const failed = page.getByTestId('shell-status').locator('[data-chip="failed"]')
    await expect(failed).toHaveClass(/danger/)
    const card = page.locator('.ops-cell[data-cell="failure-rate"]')
    await expect(card.locator('strong')).toHaveText('0.05%')
    await expect(card).toHaveAttribute('data-tone', 'neutral')
    const strong = card.locator('strong')
    expect(await strong.evaluate((e) => getComputedStyle(e).color)).not.toBe(await token(page, '--sig-danger'))
    expect(await strong.evaluate((e) => getComputedStyle(e).color)).not.toBe(await token(page, '--sig-warn'))
    expect(await card.evaluate((e) => getComputedStyle(e).borderTopColor)).not.toBe(await token(page, '--sig-danger'))
  })

  test('2% is amber (chip and card), and the failed chip is still red', async ({ page }) => {
    await page.setViewportSize({ width: 1280, height: 800 })
    await rateStats(page, 2, 98)
    await page.goto('/#/')
    const chip = page.getByTestId('shell-status').locator('[data-chip="failure-rate"]')
    await expect(chip).toHaveClass(/warn/)
    await expect(page.locator('.ops-cell[data-cell="failure-rate"]')).toHaveAttribute('data-tone', 'warn')
    expect(await page.locator('.ops-cell[data-cell="failure-rate"] strong').evaluate((e) => getComputedStyle(e).color)).toBe(await token(page, '--sig-warn'))
    await expect(page.getByTestId('shell-status').locator('[data-chip="failed"]')).toHaveClass(/danger/)
  })

  test('the Queues column: neutral under 1%, amber, red, in the shared colours', async ({ page }) => {
    await rewriteRpc(page, 'ListQueues', (m) => {
      const set = (name: string, failed: number, completed: number) => { const q = m.queues.find((x: any) => x.name === name); Object.assign(q, { failed: String(failed), completed: String(completed), cancelled: '0' }) }
      set('default', 1, 1999)
      set('emails', 2, 98)
      m.queues.push({ ...m.queues[0], name: 'zeta', failed: '8', completed: '92', cancelled: '0' })
    })
    await page.goto('/#/queues')
    const rate = (n: string) => page.locator('.queues-table tbody tr', { has: page.locator('.queue-link', { hasText: new RegExp(`^${n}$`) }) }).locator('td.rate')
    await expect(rate('default')).toHaveAttribute('data-level', 'neutral')
    await expect(rate('emails')).toHaveAttribute('data-level', 'warn')
    await expect(rate('zeta')).toHaveAttribute('data-level', 'danger')
    const color = (n: string) => rate(n).evaluate((e) => getComputedStyle(e).color)
    expect(await color('emails')).toBe(await token(page, '--sig-warn'))
    expect(await color('zeta')).toBe(await token(page, '--sig-danger'))
    expect(await color('default')).not.toBe(await token(page, '--sig-warn'))
    expect(await color('default')).not.toBe(await token(page, '--sig-danger'))
  })

  test('the Queues header says the one formula and that paused queues are in its Oldest pending column', async ({ page }) => {
    await page.goto('/#/queues')
    await expect(page.getByRole('columnheader', { name: /^Fail rate/ })).toHaveAttribute('title', /failed \/ \(completed \+ failed \+ cancelled\)/)
    await expect(page.getByRole('columnheader', { name: /^Oldest pending/ })).toHaveAttribute('title', /paused queues included here.*leave paused queues out/)
  })
})

test.describe('Jobs at 1280: nothing is cut off', () => {
  test.use({ viewport: { width: 1280, height: 800 } })

  test('the search placeholder and the selected status text fit their boxes, and the full names are the accessible name and a tooltip', async ({ page }) => {
    await page.goto('/#/jobs?status=attention')
    const search = page.getByLabel('Search jobs by ID or arguments')
    await expect(search).toHaveAttribute('placeholder', 'Search jobs')
    await expect(search).toHaveAttribute('title', 'Search by job ID or arguments')
    const fits = (text: string, el: Element, extra: number) => {
      const cs = getComputedStyle(el)
      const cv = document.createElement('canvas').getContext('2d')!
      cv.font = `${cs.fontStyle} ${cs.fontWeight} ${cs.fontSize} ${cs.fontFamily}`
      return { text: cv.measureText(text).width, inner: (el as HTMLElement).clientWidth - parseFloat(cs.paddingLeft) - parseFloat(cs.paddingRight) - extra }
    }
    const p = await search.evaluate((el, f) => { const fn = new Function('t', 'e', 'x', `return (${f})(t, e, x)`); return fn((el as HTMLInputElement).placeholder, el, 0) }, fits.toString())
    expect(p.text).toBeLessThanOrEqual(p.inner)
    const status = page.getByLabel('Filter by status')
    await expect(status).toHaveValue('attention')
    const s = await status.evaluate((el, f) => { const sel = el as HTMLSelectElement; const fn = new Function('t', 'e', 'x', `return (${f})(t, e, x)`); return fn(sel.options[sel.selectedIndex].text, el, 28) }, fits.toString())
    expect(s.text).toBeLessThanOrEqual(s.inner)
    await expect(status.locator('option[value="attention"]')).toHaveText('Needs attention')
  })

  test('Clear filters is absent when nothing is filtered, present when something is', async ({ page }) => {
    await page.goto('/#/jobs?all=1')
    await expect(page.locator('.jobs-table')).toBeVisible()
    await expect(page.getByRole('button', { name: 'Clear filters', exact: true })).toHaveCount(0)
    await page.goto('/#/jobs?status=failed')
    await expect(page.getByRole('button', { name: 'Clear filters', exact: true })).toBeVisible()
  })

  test('Views sits with the page actions, on the title row, and its panel stays inside the viewport', async ({ page }) => {
    await page.goto('/#/jobs?status=attention')
    const views = page.getByRole('button', { name: /^Views/ })
    const header = await box(page.locator('.page-header'))
    const v = await box(views)
    expect(v.y).toBeGreaterThanOrEqual(header.y - 1)
    expect(v.b).toBeLessThanOrEqual(header.b + 1)
    await views.click()
    const panel = await box(page.getByRole('group', { name: 'Saved views' }))
    expect(panel.x).toBeGreaterThanOrEqual(0)
    expect(panel.r).toBeLessThanOrEqual(1280)
  })
})

test.describe('Queues at 375: the key and the fraction', () => {
  test.use({ viewport: { width: 375, height: 812 } })

  test('the Mix key shares the row with the name filter (not alone on its own row)', async ({ page }) => {
    await page.goto('/#/queues')
    const input = await box(page.getByLabel('Filter queues by name'))
    const key = await box(page.locator('details.mix-key'))
    expect(Math.abs((input.y + input.h / 2) - (key.y + key.h / 2))).toBeLessThanOrEqual(8)
    expect(key.x).toBeGreaterThanOrEqual(input.r - 1)
  })

  test('"46.7%" and "7 / 15" are stacked, and "/ 15" never wraps away from the 7', async ({ page }) => {
    await page.goto('/#/queues')
    const dd = page.locator('.cards .card', { hasText: 'default' }).locator('dd.rate')
    const pct = await box(dd.locator('.pct'))
    const frac = dd.locator('.fraction')
    const fb = await box(frac)
    expect(fb.y).toBeGreaterThanOrEqual(pct.b - 1)
    expect(fb.h).toBeLessThanOrEqual(20)
    expect(await frac.evaluate((e) => getComputedStyle(e).whiteSpace)).toBe('nowrap')
    await expect(frac).toHaveText(/^\d+ \/ \d+$/)
  })
})

test.describe('workflow groups say what their children say', () => {
  const badge = (page: Page) => page.locator('.fanout-label .status')

  test('a stored "pending" group beside a running and a completed child reads running', async ({ page }) => {
    await noLiveStream(page)
    await rewriteRpc(page, 'GetWorkflow', (m) => {
      m.fanOuts[0].status = 'pending'
      m.children[0].status = 'completed'
      m.children[1].status = 'running'
      m.children[2].status = 'pending'
    })
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(badge(page)).toHaveText(/running/i)
  })

  test('any failed child makes the group failed; all completed makes it completed', async ({ page }) => {
    await noLiveStream(page)
    await rewriteRpc(page, 'GetWorkflow', (m) => {
      m.fanOuts[0].status = 'pending'
      m.children[0].status = 'failed'
      m.children[1].status = 'running'
    })
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(badge(page)).toHaveText(/failed/i)
    const second = await page.context().newPage()
    await rewriteRpc(second, 'GetWorkflow', (m) => {
      m.fanOuts[0].status = 'pending'
      for (const c of m.children) c.status = 'completed'
    })
    await second.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(second.locator('.fanout-label .status')).toHaveText(/completed/i)
    await second.close()
  })
})

test.describe('the "this job" mark is never clipped', () => {
  for (const w of [1024, 1280, 1440]) {
    test(`at ${w}, with a long type name that needs an ellipsis`, async ({ page }) => {
      await noLiveStream(page)
      await page.setViewportSize({ width: w, height: 900 })
      const longType = 'GenerateMonthlyCustomerReports'
      await rewriteRpc(page, 'GetWorkflow', (m) => { m.children[0].type = longType })
      await rewriteRpc(page, 'GetJob', (m) => { m.job.type = longType }, (r) => r.id === JOBS.WORKFLOW_CHILD_1)
      await page.goto(`/#/jobs/${JOBS.WORKFLOW_CHILD_1}`)
      const here = page.locator('.waterfall-chart .here')
      await expect(here).toHaveCount(1)
      await expect(here).toHaveText('this job')
      const h = await box(here)
      const gutter = await box(page.locator('.waterfall-chart .row-current .label-gutter, .waterfall-chart [aria-current="true"] .label-gutter').first())
      const link = await box(page.locator('.waterfall-chart [aria-current="true"] .job-link').first())
      // whole inside its link and its gutter: no edge cut by a parent's overflow
      expect(h.x).toBeGreaterThanOrEqual(link.x - 0.5)
      expect(h.r).toBeLessThanOrEqual(link.r + 0.5)
      expect(h.r).toBeLessThanOrEqual(gutter.r + 0.5)
      // and the mark's own text is not clipped by its own box
      expect(await here.evaluate((e) => e.scrollWidth <= e.clientWidth)).toBe(true)
      // it is the NAME that gets the ellipsis, not the mark
      const name = page.locator('.waterfall-chart [aria-current="true"] .job-type')
      expect(await name.evaluate((e) => e.scrollWidth > e.clientWidth)).toBe(true)
      const nb = await box(name)
      expect(nb.r).toBeLessThanOrEqual(h.x + 0.5)
    })
  }
})

test('cron expressions are said in words, weekdays and fixed dates included', async ({ page }) => {
  await rewriteRpc(page, 'ListScheduledJobs', (m) => {
    const base = m.jobs[0]
    m.jobs = [
      { ...base, name: 'digest', schedule: '0 8 * * 1-5' },
      { ...base, name: 'rotate', schedule: '0 0 30 2 *', neverFires: true, nextRun: undefined },
      { ...base, name: 'weekly', schedule: '0 4 * * 0' },
    ]
  })
  await page.goto('/#/scheduled')
  const prose = (name: string) => page.locator('.scheduled-table tbody tr', { hasText: name }).locator('.cron-cell span')
  await expect(prose('digest')).toHaveText('every weekday at 8 AM')
  await expect(prose('rotate')).toHaveText('every year on 30 February at midnight')
  await expect(prose('weekly')).toHaveText('every Sunday at 4 AM')
})

test('375: the Key popover opens under its own button, right-aligned with it, never over the title or the counts', async ({ page }) => {
  await page.setViewportSize({ width: 375, height: 812 })
  await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
  await expect(page.locator('.waterfall-chart [role=treeitem]').first()).toBeVisible()
  const summary = page.locator('.key summary')
  const sb = await box(summary)
  await summary.click()
  const legend = page.getByRole('list', { name: 'Status legend' })
  await expect(legend).toBeVisible()
  const pb = await box(legend)
  const stats = await box(page.locator('.summary-stats'))
  const title = await box(page.locator('.waterfall-chart h2'))
  expect(pb.y).toBeGreaterThanOrEqual(sb.b - 1)
  expect(Math.abs(pb.r - sb.r)).toBeLessThanOrEqual(1)
  expect(pb.y).toBeGreaterThanOrEqual(stats.b - 1)
  expect(pb.y).toBeGreaterThanOrEqual(title.b - 1)
  expect(pb.x).toBeGreaterThanOrEqual(0)
})

test.describe('the rpc test helper only swallows the teardown race', () => {
  // A stand-in Page and Route: no browser needed. `fetchError` is what route.fetch() throws, `mutate` is the test's own.
  async function handlerFor(opts: { closed?: boolean; fetchError?: Error; mutate?: () => void }) {
    let handler: ((route: any) => Promise<void>) | undefined
    const fake = { isClosed: () => !!opts.closed, route: async (_m: unknown, h: (route: any) => Promise<void>) => { handler = h } } as unknown as Page
    await rewriteRpc(fake, 'GetStats', opts.mutate ?? (() => {}))
    const route = {
      request: () => ({ postDataJSON: () => ({}) }),
      fetch: async () => { if (opts.fetchError) throw opts.fetchError; return { json: async () => ({ result: {} }), status: () => 200, headers: () => ({}) } },
      fulfill: async () => {},
      continue: async () => {},
    }
    return () => handler!(route)
  }

  test('an error thrown by the test\'s own mutate always surfaces, even when its text looks like the race', async () => {
    await expect((await handlerFor({ mutate: () => { throw new Error('boom from mutate') } }))()).rejects.toThrow('boom from mutate')
    await expect((await handlerFor({ mutate: () => { throw new Error('Target page, context or browser has been closed') } }))()).rejects.toThrow('Target page')
    await expect((await handlerFor({ closed: true, mutate: () => { throw new Error('boom') } }))()).rejects.toThrow('boom')
  })

  test('a fetch that fails because the context is closing is the teardown race: swallowed, even while isClosed() is still false', async () => {
    await expect((await handlerFor({ fetchError: new Error('route.fetch: Target page, context or browser has been closed') }))()).resolves.toBeUndefined()
    await expect((await handlerFor({ fetchError: new Error('apiResponse.json: Response has been disposed') }))()).resolves.toBeUndefined()
  })

  test('any other fetch failure with the page alive surfaces', async () => {
    await expect((await handlerFor({ fetchError: new Error('net::ERR_CONNECTION_REFUSED') }))()).rejects.toThrow('ERR_CONNECTION_REFUSED')
  })
})
