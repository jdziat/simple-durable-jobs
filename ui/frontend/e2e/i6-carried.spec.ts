import { expect, test, type Locator, type Page } from '@playwright/test'
import { failRpc, noLiveStream, rewriteRpc } from './helpers/rpc'
import { JOBS } from './helpers/seed-data'

// I6 carried defects: the app bar never clips or overlaps at any width, the heartbeat always says a word,
// the stale strip and reload buttons say what they are doing, and a few polish items the gates left open.
// Read-only against the shared seed (7 failed, an oldest pending job ~2h old, 2 active workers); every
// failure is stubbed per page. Named so it sorts before queues.spec.ts, which purges the seeded failures.

type Box = { x: number; y: number; r: number; b: number; w: number; h: number }

async function box(locator: Locator): Promise<Box> {
  const b = await locator.evaluate((el) => {
    const r = el.getBoundingClientRect()
    return { x: r.left, y: r.top, r: r.right, b: r.bottom, w: r.width, h: r.height }
  })
  return b
}

const overlaps = (a: Box, c: Box) => a.x < c.r - 0.5 && c.x < a.r - 0.5 && a.y < c.b - 0.5 && c.y < a.b - 0.5

/** The visible pieces of the app bar: every one must sit inside it, and no two may overlap. */
async function barBoxes(page: Page) {
  return page.evaluate(() => {
    const bar = document.querySelector('header.ticker')!.getBoundingClientRect()
    const wanted = ['.app-identity', '.clock', '.heartbeat', '.shell-status .chip', '.shell-status .all-clear', '.live-toggle', '.density-toggle', '.theme-toggle', '.cmd-chip']
    const out: Array<{ sel: string; text: string; x: number; y: number; r: number; b: number; clipped: boolean }> = []
    for (const sel of wanted) {
      for (const el of Array.from(document.querySelectorAll(`header.ticker ${sel}`))) {
        const cs = getComputedStyle(el)
        const r = el.getBoundingClientRect()
        if (cs.display === 'none' || r.width === 0 || r.height === 0) continue
        out.push({ sel, text: (el.textContent ?? '').trim().replace(/\s+/g, ' ').slice(0, 40), x: r.left, y: r.top, r: r.right, b: r.bottom, clipped: el.scrollWidth > el.clientWidth + 1 && cs.overflow !== 'visible' })
      }
    }
    return { bar: { x: bar.left, y: bar.top, r: bar.right, b: bar.bottom }, items: out }
  })
}

async function expectBarClean(page: Page, where: string) {
  const { bar, items } = await barBoxes(page)
  expect(items.length, `${where}: the bar has visible parts`).toBeGreaterThan(3)
  for (const it of items) {
    expect(it.x, `${where}: ${it.sel} "${it.text}" starts inside the bar`).toBeGreaterThanOrEqual(bar.x - 0.5)
    expect(it.r, `${where}: ${it.sel} "${it.text}" ends inside the bar`).toBeLessThanOrEqual(bar.r + 0.5)
    expect(it.b, `${where}: ${it.sel} "${it.text}" is inside the bar vertically`).toBeLessThanOrEqual(bar.b + 0.5)
    expect(it.clipped, `${where}: ${it.sel} "${it.text}" is not clipped by its own box`).toBe(false)
  }
  for (let i = 0; i < items.length; i++) {
    for (let j = i + 1; j < items.length; j++) {
      const a = items[i]
      const c = items[j]
      // Nested boxes (the strip's chips inside the strip) are listed once, by the chip.
      expect(overlaps({ ...a, w: 0, h: 0 }, { ...c, w: 0, h: 0 }), `${where}: "${a.text}" overlaps "${c.text}"`).toBe(false)
    }
  }
}

/** Every chip must be fully inside the strip's own box (the strip is where its room ends). */
async function expectChipsInStrip(page: Page, where: string) {
  const r = await page.evaluate(() => {
    const strip = document.querySelector('.shell-status')
    if (!strip) return { n: 0, bad: [] as string[] }
    const s = strip.getBoundingClientRect()
    const bad: string[] = []
    const chips = Array.from(strip.querySelectorAll('.chip, .all-clear')).filter((c) => getComputedStyle(c).display !== 'none')
    for (const c of chips) {
      const b = c.getBoundingClientRect()
      if (b.width > 0 && (b.right > s.right + 0.5 || b.left < s.left - 0.5)) bad.push(`${(c.textContent ?? '').trim().slice(0, 24)} ${Math.round(b.left)}-${Math.round(b.right)} vs strip ${Math.round(s.left)}-${Math.round(s.right)}`)
    }
    return { n: chips.length, bad }
  })
  expect(r.n, `${where}: the strip shows chips`).toBeGreaterThan(0)
  expect(r.bad, `${where}: a chip pokes out of the strip`).toEqual([])
}

async function open(page: Page, hash = '/#/') {
  await page.goto(hash)
  await expect(page.locator('header.ticker')).toBeVisible()
  await expect(page.getByTestId('shell-status')).toBeVisible({ timeout: 15_000 })
}

// ---------------------------------------------------------------------------------------------------------
// A1. The app bar at 1024 / 1280 / 1440 and 375, in every attention state.
// ---------------------------------------------------------------------------------------------------------

const WIDTHS = [1024, 1280, 1440, 375] as const

test.describe('A1: the app bar never clips a chip or runs a box under its neighbour', () => {
  for (const w of WIDTHS) {
    test(`attention (failed, rate, oldest pending) at ${w}`, async ({ page }) => {
      await page.setViewportSize({ width: w, height: 800 })
      await open(page)
      const strip = page.getByTestId('shell-status')
      await expect(strip).toHaveAttribute('data-state', 'attention')
      if (w < 640) {
        // Phones: the chips are ONE summary chip in the one-row bar (the details are covered in i6-followup).
        await expect(page.getByTestId('shell-summary')).toBeVisible()
        await expect(strip.locator('[data-chip="failed"]')).toHaveCount(0)
      } else {
        await expect(strip.locator('[data-chip="failed"]')).toBeVisible()
        await expect(strip.locator('[data-chip="oldest-pending"]')).toBeVisible()
        await expectChipsInStrip(page, `attention@${w}`)
      }
      await expectBarClean(page, `attention@${w}`)
      // The Live toggle has its own slot: the strip ends before it starts.
      if (w >= 768) {
        const s = await box(strip)
        const live = await box(page.getByTestId('live-toggle'))
        expect(s.r).toBeLessThanOrEqual(live.x + 0.5)
        const hb = await box(page.locator('.heartbeat'))
        expect(hb.r).toBeLessThanOrEqual(s.x + 0.5)
      }
    })

    test(`frozen lists (the longest heartbeat text) at ${w}`, async ({ page }) => {
      await page.setViewportSize({ width: w, height: 800 })
      await open(page)
      await page.getByTestId('live-toggle').click()
      await expect(page.getByTestId('live-toggle')).toHaveAttribute('data-mode', 'paused')
      await expectBarClean(page, `frozen@${w}`)
      await expectChipsInStrip(page, `frozen@${w}`)
    })

    test(`stale at ${w}`, async ({ page }) => {
      await page.setViewportSize({ width: w, height: 800 })
      await noLiveStream(page)
      await open(page)
      await failRpc(page, 'GetStats', 500, 'unavailable', 'blip')
      await expect(page.getByTestId('shell-stale')).toBeVisible({ timeout: 9000 })
      await expectBarClean(page, `stale@${w}`)
    })
  }

  test('four chips at 1024 (no workers too) still fit whole, even with a frozen heartbeat', async ({ page }) => {
    await rewriteRpc(page, 'GetStats', (m) => {
      m.activeWorkers = 0
      m.totalFailed = '12345'
      m.totalCompleted = '200'
      m.totalPending = '2'
      m.queues = m.queues.map((q: any, i: number) => (i === 0 ? { ...q, pending: '2', oldestPendingAt: new Date(Date.now() - 125 * 3600e3).toISOString() } : q))
    })
    await page.setViewportSize({ width: 1024, height: 800 })
    await open(page)
    await expect(page.getByTestId('shell-status').locator('[data-chip="no-workers"]')).toBeVisible()
    await page.getByTestId('live-toggle').click()
    await expectBarClean(page, 'four-chips@1024 frozen')
    await expectChipsInStrip(page, 'four-chips@1024 frozen')
    await expect(page.getByTestId('shell-status').locator('a.chip:visible')).not.toHaveCount(0)
  })

  test('the strip steps down by room, not by viewport: long wording, short wording, then the rate chip leaves whole', async ({ page }) => {
    await open(page)
    const wording = async () => {
      const rate = page.getByTestId('shell-status').locator('[data-chip="failure-rate"]')
      if (!(await rate.evaluate((el) => getComputedStyle(el).display !== 'none'))) return 'gone'
      return (await rate.locator('.chip-long').evaluate((el) => getComputedStyle(el).display !== 'none')) ? 'long' : 'short'
    }
    await page.setViewportSize({ width: 1024, height: 800 })
    expect(await wording()).toBe('gone')
    await page.setViewportSize({ width: 1280, height: 800 })
    expect(await wording()).toBe('long')
    await page.setViewportSize({ width: 1920, height: 800 })
    expect(await wording()).toBe('long')
    // Frozen, the heartbeat text is the longest on the bar and the strip has less room: the short wording.
    await page.setViewportSize({ width: 1280, height: 800 })
    await page.getByTestId('live-toggle').click()
    await expect(page.getByTestId('live-toggle')).toHaveAttribute('data-mode', 'paused')
    expect(await wording()).toBe('short')
  })

  test('the Live toggle keeps one width across its states (nothing beside it shifts)', async ({ page }) => {
    await page.setViewportSize({ width: 1280, height: 800 })
    await open(page)
    const live = page.getByTestId('live-toggle')
    const before = await box(live)
    await live.click()
    await expect(live).toHaveAttribute('data-mode', 'paused')
    const after = await box(live)
    expect(Math.abs(after.w - before.w)).toBeLessThanOrEqual(1)
    expect(Math.abs(after.x - before.x)).toBeLessThanOrEqual(1)
  })
})

// ---------------------------------------------------------------------------------------------------------
// A2. The heartbeat always says a word; the Live toggle names the stream, not the stats.
// ---------------------------------------------------------------------------------------------------------

test.describe('A2: the heartbeat keeps a word when stale; the toggle does not say Connecting', () => {
  test('stale: the heartbeat text is "stale" (1280) and the compact age is "stale" (375): never a red dot alone', async ({ page }) => {
    await noLiveStream(page)
    await open(page)
    await failRpc(page, 'GetStats', 500, 'unavailable', 'blip')
    await expect(page.getByTestId('shell-stale')).toBeVisible({ timeout: 9000 })
    await expect(page.locator('.heartbeat')).toHaveClass(/stale/)
    await expect(page.locator('.heartbeat-text')).toHaveText('stale')
    await expect(page.locator('.heartbeat-age')).toHaveText('stale')
    await page.setViewportSize({ width: 375, height: 812 })
    await expect(page.locator('.heartbeat-age')).toBeVisible()
    await expect(page.locator('.heartbeat-age')).toHaveText('stale')
  })

  test('a live stream whose first stats have not arrived says Live; the heartbeat (stats) says connecting', async ({ page }) => {
    let release!: () => void
    const gate = new Promise<void>((r) => { release = r })
    await page.route('**/jobs.v1.JobsService/GetStats', async (route) => { await gate; await route.continue() })
    await page.goto('/#/jobs?all=1')
    await expect(page.locator('.heartbeat-text')).toHaveText('connecting')
    // The stream connects on its own; the toggle never borrows the stats word.
    await expect(page.getByTestId('live-toggle')).toHaveAttribute('data-mode', 'live', { timeout: 6000 })
    await expect(page.getByTestId('live-toggle')).toContainText('Live')
    await expect(page.getByTestId('live-toggle')).not.toContainText('Connecting')
    await expect(page.locator('.heartbeat-text')).toHaveText('connecting')
    release()
    await expect(page.locator('.heartbeat-text')).toHaveText(/^updated \d+s ago$/)
  })
})

// ---------------------------------------------------------------------------------------------------------
// A3. (the unused `stale` flag on a status chip is guarded in statusStrip.test.ts: no chip carries it, and the
// stale strip is ONE chip.) Here: the rendered strip says "stale" only in the stale state.
// ---------------------------------------------------------------------------------------------------------

test('A3: fresh chips never say stale; a stale strip is one chip and no problem chips', async ({ page }) => {
  await open(page)
  const names = await page.getByTestId('shell-status').locator('a.chip').evaluateAll((els) => els.map((e) => e.getAttribute('aria-label') ?? ''))
  expect(names.length).toBeGreaterThan(0)
  for (const n of names) expect(n).not.toContain('stale')
  await noLiveStream(page)
  await failRpc(page, 'GetStats', 500, 'unavailable', 'blip')
  await expect(page.getByTestId('shell-stale')).toBeVisible({ timeout: 9000 })
  await expect(page.getByTestId('shell-status').locator('a.chip')).toHaveCount(0)
})

// ---------------------------------------------------------------------------------------------------------
// A4. Reload says it is working; the workflow page shows a stale strip; the frozen notice has one border.
// ---------------------------------------------------------------------------------------------------------

/** Holds a response until released, so "in flight" can be observed. */
async function hold(page: Page, method: string) {
  let release!: () => void
  const gate = new Promise<void>((r) => { release = r })
  let held = false
  await page.route((u) => new URL(u).pathname === `/jobs.v1.JobsService/${method}`, async (route) => {
    held = true
    await gate
    await route.continue()
  })
  return { release: () => release(), get held() { return held } }
}

test.describe('A4: reload buttons say they are working', () => {
  test('job failed-load page: Reload is disabled and reads "Reloading…" while the read is in flight, then recovers', async ({ page }) => {
    const failing = await failRpc(page, 'GetJob', 500, 'internal', 'boom')
    await page.goto(`/#/jobs/${JOBS.COMPLETED_2}`)
    const reload = page.locator('.page-state').getByRole('button', { name: 'Reload', exact: true })
    await expect(reload).toBeVisible()
    failing.stop()
    const gate = await hold(page, 'GetJob')
    await reload.click()
    const busy = page.locator('.page-state').getByRole('button', { name: 'Reloading…' })
    await expect(busy).toBeDisabled()
    await expect(busy).toHaveAttribute('aria-busy', 'true')
    gate.release()
    await expect(page.locator('.job-detail .header h1')).toHaveText(/\S/)
    await expect(page.locator('.page-state[data-kind="failed"]')).toHaveCount(0)
  })

  test('workflow failed-load page: Reload is disabled and reads "Reloading…" while the read is in flight', async ({ page }) => {
    const failing = await failRpc(page, 'GetWorkflow', 500, 'internal', 'boom')
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    const reload = page.locator('.page-state').getByRole('button', { name: 'Reload', exact: true })
    await expect(reload).toBeVisible()
    failing.stop()
    const gate = await hold(page, 'GetWorkflow')
    await reload.click()
    await expect(page.locator('.page-state').getByRole('button', { name: 'Reloading…' })).toBeDisabled()
    gate.release()
    await expect(page.locator('.waterfall-chart')).toBeVisible()
  })

  test('the stale strip Reload is also disabled while it reads', async ({ page }) => {
    await noLiveStream(page)
    // A running job polls (a finished one does not), so a failing poll can follow a good load.
    await page.goto(`/#/jobs/${JOBS.RUNNING_1}`)
    await expect(page.locator('.job-detail .header h1')).toHaveText(/\S/)
    const failing = await failRpc(page, 'GetJob', 500, 'unavailable', 'blip')
    const strip = page.getByTestId('job-stale')
    await expect(strip).toBeVisible({ timeout: 12_000 })
    failing.stop()
    const gate = await hold(page, 'GetJob')
    await strip.getByRole('button', { name: 'Reload' }).click()
    await expect(strip.getByRole('button', { name: 'Reloading…' })).toBeDisabled()
    gate.release()
    await expect(strip).toBeHidden()
  })
})

test.describe('A4: the workflow page shows the stale strip when a poll fails after a good load', () => {
  test('a failing poll keeps the chart and adds the strip with the last good time; Reload clears it', async ({ page }) => {
    await noLiveStream(page)
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(page.locator('.waterfall-chart')).toBeVisible()
    await expect(page.getByTestId('workflow-stale')).toHaveCount(0)
    const failing = await failRpc(page, 'GetWorkflow', 500, 'unavailable', 'blip')
    const strip = page.getByTestId('workflow-stale')
    await expect(strip).toBeVisible({ timeout: 12_000 })
    await expect(strip).toContainText('last good read')
    await expect(page.locator('.waterfall-chart')).toBeVisible()
    await expect(page.locator('.page-state')).toHaveCount(0)
    failing.stop()
    await strip.getByRole('button', { name: 'Reload' }).click()
    await expect(strip).toBeHidden()
    await expect(page.locator('.waterfall-chart')).toBeVisible()
  })

  test('375: the strip keeps its timestamp (HH:MM) beside Stale and Reload', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 812 })
    await noLiveStream(page)
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(page.locator('.waterfall-chart')).toBeVisible()
    await failRpc(page, 'GetWorkflow', 500, 'unavailable', 'blip')
    const strip = page.getByTestId('workflow-stale')
    await expect(strip).toBeVisible({ timeout: 12_000 })
    await expect(strip.locator('.when-short')).toBeVisible()
    await expect(strip.locator('.when-short')).toHaveText(/^last good \d\d:\d\d$/)
    await expect(strip.locator('.when-long')).toBeHidden()
    const b = await box(strip)
    expect(b.r).toBeLessThanOrEqual(375 + 0.5)
    expect(b.x).toBeGreaterThanOrEqual(0)
  })

  test('375: the job page strip keeps its timestamp too', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 812 })
    await noLiveStream(page)
    await page.goto(`/#/jobs/${JOBS.RUNNING_1}`)
    await expect(page.locator('.job-detail .header h1')).toHaveText(/\S/)
    await failRpc(page, 'GetJob', 500, 'unavailable', 'blip')
    const strip = page.getByTestId('job-stale')
    await expect(strip).toBeVisible({ timeout: 12_000 })
    await expect(strip.locator('.when-short')).toHaveText(/^last good \d\d:\d\d$/)
  })
})

test('A4: the frozen notice has ONE border (the dashed warn edge); the Resume button owns its own', async ({ page }) => {
  await open(page)
  await page.getByTestId('live-toggle').click()
  const notice = page.getByTestId('frozen-notice')
  await expect(notice).toBeVisible()
  const css = await notice.evaluate((el) => { const cs = getComputedStyle(el); return { style: cs.borderTopStyle, width: cs.borderTopWidth } })
  expect(css).toEqual({ style: 'dashed', width: '2px' })
  const resume = notice.getByRole('button', { name: 'Resume' })
  const rcss = await resume.evaluate((el) => { const cs = getComputedStyle(el); return { top: cs.borderTopWidth, right: cs.borderRightWidth, bottom: cs.borderBottomWidth, left: cs.borderLeftWidth, radius: cs.borderTopLeftRadius } })
  // The button's rendered border is one value on every side and its corners are rounded like the controls. (The
  // dead longhand lines above the shorthand never changed this result; src/lib/cssShorthand.test.ts is what fails
  // if such lines come back.)
  expect(rcss.top).toBe(rcss.left)
  expect(rcss.top).toBe(rcss.right)
  expect(rcss.top).toBe(rcss.bottom)
  expect(parseFloat(rcss.top)).toBeGreaterThan(0)
  expect(parseFloat(rcss.radius)).toBeGreaterThan(0)
  const nb = await box(notice)
  const rb = await box(resume)
  expect(rb.r).toBeLessThanOrEqual(nb.r + 0.5)
  expect(rb.b).toBeLessThanOrEqual(nb.b + 0.5)
})

// ---------------------------------------------------------------------------------------------------------
// A6. 375 waterfall chrome and the orphan separator.
// ---------------------------------------------------------------------------------------------------------

test.describe('A6: 375 waterfall chrome stays short', () => {
  test.use({ viewport: { width: 375, height: 812 } })

  async function chrome(page: Page) {
    const chart = await box(page.locator('.waterfall-chart'))
    const first = await box(page.locator('.waterfall-chart [role=treeitem]').first())
    return first.y - chart.y
  }

  test('with nothing failed the chrome above the first bar is <= 150px, the Key is a popover and the scale note is one line', async ({ page }) => {
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(page.locator('.waterfall-chart [role=treeitem]').first()).toBeVisible()
    expect(await chrome(page)).toBeLessThanOrEqual(150)
    const note = page.locator('.scale-note.compact-note')
    await expect(note).toBeVisible()
    expect((await box(note)).h).toBeLessThanOrEqual(34)
    // The whole sentence is still there for assistive tech and the tooltip.
    await expect(page.getByRole('note').filter({ hasText: 'Scale: finished jobs only. A slanted break' })).toHaveCount(1)
    await expect(note).toHaveAttribute('title', /slanted break/)
    // Opening the Key moves nothing below it (it is a popover).
    const before = await chrome(page)
    await page.locator('.key summary').click()
    await expect(page.getByRole('list', { name: 'Status legend' })).toBeVisible()
    expect(await chrome(page)).toBe(before)
    const pop = await box(page.getByRole('list', { name: 'Status legend' }))
    expect(pop.x).toBeGreaterThanOrEqual(0)
    expect(pop.r).toBeLessThanOrEqual(375)
  })

  test('with a failed job the toggle and the Key share ONE row and the chrome is still <= 150px', async ({ page }) => {
    await rewriteRpc(page, 'GetWorkflow', (m) => { m.children[2].status = 'failed'; m.children[2].lastError = 'boom' })
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    const toggle = page.getByRole('button', { name: /Show failed only/ })
    await expect(toggle).toBeVisible()
    const t = await box(toggle)
    const k = await box(page.locator('.key summary'))
    expect(Math.abs(t.y - k.y)).toBeLessThanOrEqual(1)
    expect(k.x).toBeGreaterThanOrEqual(t.r - 0.5)
    expect(await chrome(page)).toBeLessThanOrEqual(150)
  })

  test('no orphan "|" separator is drawn on the wrapped meta row, and the total sits on the title row', async ({ page }) => {
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(page.locator('.waterfall-chart [role=treeitem]').first()).toBeVisible()
    const seps = await page.locator('.stat-sep').evaluateAll((els) => els.map((e) => getComputedStyle(e).display))
    expect(seps.length).toBeGreaterThan(0)
    for (const d of seps) expect(d).toBe('none')
    const title = await box(page.locator('.waterfall-chart h2'))
    const total = await box(page.locator('.stat-total-title'))
    expect(Math.abs((total.y + total.h / 2) - (title.y + title.h / 2))).toBeLessThanOrEqual(12)
    await expect(page.locator('.stat-total-title')).toHaveText(/\d/)
    await expect(page.locator('.stat-total-inline')).toBeHidden()
  })
})

// ---------------------------------------------------------------------------------------------------------
// A7. Queues menu: only "Purge failed" is danger.
// ---------------------------------------------------------------------------------------------------------

test('A7: in the Queues row menu only Purge failed is danger-coloured; Purge completed and Retry failed are neutral', async ({ page }) => {
  await page.goto('/#/queues')
  await expect(page.locator('.queues-table tbody tr').first()).toBeVisible()
  const row = page.locator('.queues-table tbody tr', { has: page.locator('.queue-link', { hasText: /^default$/ }) })
  await row.getByRole('button', { name: /More actions for queue default/ }).click()
  const colour = (c: string) => page.locator(c).first().evaluate((e) => getComputedStyle(e).color)
  const danger = await page.evaluate(() => { const p = document.createElement('i'); p.style.color = 'var(--sig-danger)'; document.body.append(p); const c = getComputedStyle(p).color; p.remove(); return c })
  await expect(page.locator('.btn-purge-secondary')).toBeVisible()
  expect(await colour('.btn-purge')).toBe(danger)
  expect(await colour('.btn-purge-secondary')).not.toBe(danger)
  expect(await colour('.btn-retry-failed')).not.toBe(danger)
  // Neutral means the same colour as the other neutral item.
  expect(await colour('.btn-purge-secondary')).toBe(await colour('.btn-retry-failed'))
})

test('a paused queue does not widen the Queues table: it fits its box at 1280 and its row menu stays open', async ({ page }) => {
  await rewriteRpc(page, 'ListQueues', (m) => {
    const i = m.queues.findIndex((q: { name: string }) => q.name === 'emails')
    m.queues[i] = { ...m.queues[i], isPaused: true, pending: '2' }
  })
  await page.setViewportSize({ width: 1280, height: 720 })
  await page.goto('/#/queues')
  const row = page.locator('.queues-table tbody tr', { hasText: 'emails' })
  await expect(row.getByText('Queue paused')).toBeVisible()
  // "Queue paused" and "backlog growing" wrap under the name; the table never scrolls sideways inside its box.
  const widths = await page.locator('.table-scroll').evaluate((el) => ({ scroll: el.scrollWidth, box: el.clientWidth }))
  expect(widths.scroll).toBeLessThanOrEqual(widths.box)
  // A sideways scroll of that box would close an open row menu (the menu treats any scroll as "moved away").
  await row.getByRole('button', { name: /More actions for queue emails/ }).click()
  const items = row.getByRole('menuitem')
  await expect(items.first()).toBeVisible()
  // A negative: the menu closes on any scroll, and a late sideways scroll would be a task or two after the click; a beat
  // longer than that is the only way to observe that it did NOT close.
  await page.waitForTimeout(1200)
  await expect(items.first()).toBeVisible()
})

// ---------------------------------------------------------------------------------------------------------
// A9. Calm cards: zeros are smaller and quieter, and the card gives up its raised fill.
// ---------------------------------------------------------------------------------------------------------

test('A9: on a calm page every zero verdict figure is smaller than a real one and its card has no fill', async ({ page }) => {
  await rewriteRpc(page, 'GetStats', (m) => {
    m.totalFailed = '0'
    m.totalPending = '0'
    m.totalRunning = '0'
    m.totalRetrying = '0'
    m.totalPaused = '0'
    m.totalWaiting = '0'
    m.totalCancelled = '0'
    m.totalCompleted = '40'
    m.activeWorkers = 2
    m.queues = m.queues.map((q: any) => ({ ...q, failed: '0', pending: '0', running: '0', retrying: '0', paused: '0', waiting: '0', cancelled: '0', oldestPendingAt: undefined }))
  })
  await page.goto('/#/')
  await expect(page.locator('.verdict[data-state="calm"]')).toBeVisible()
  const size = (l: Locator) => l.evaluate((e) => parseFloat(getComputedStyle(e).fontSize))
  const workers = page.locator('.ops-cell[data-cell="workers"] strong')
  await expect(workers).toHaveText('2')
  const quietCells = page.locator('.ops-cell.quiet')
  expect(await quietCells.count()).toBeGreaterThanOrEqual(3)
  const real = await size(workers)
  for (const cell of await quietCells.all()) {
    expect(await size(cell.locator('strong'))).toBeLessThan(real)
    expect(await cell.evaluate((e) => getComputedStyle(e).backgroundColor)).toBe('rgba(0, 0, 0, 0)')
  }
  // The live (not quiet) cell keeps its card.
  expect(await page.locator('.ops-cell[data-cell="workers"]').evaluate((e) => getComputedStyle(e).backgroundColor)).not.toBe('rgba(0, 0, 0, 0)')
  // Census zeros are smaller than census counts too.
  const zero = page.locator('.stat-cell.quiet .stat-value').first()
  const count = page.locator('.stat-cell:not(.quiet) .stat-value').first()
  if (await count.count()) expect(await size(zero)).toBeLessThan(await size(count))
})

// ---------------------------------------------------------------------------------------------------------
// A10. The retry caption sits under the pair, adjacent to Retry, never between Retry and Delete.
// ---------------------------------------------------------------------------------------------------------

test.describe('A10: the retry caption is under the Retry / Delete pair', () => {
  for (const [label, size] of [['1280', { width: 1280, height: 800 }], ['375', { width: 375, height: 812 }]] as const) {
    test(`at ${label}: Retry and Delete are adjacent and the caption is below both`, async ({ page }) => {
      await page.setViewportSize(size)
      await page.goto(`/#/jobs/${JOBS.FAILED_4}`)
      const retry = await box(page.locator('.actions .btn-retry'))
      const del = await box(page.locator('.actions .btn-delete'))
      const note = await box(page.locator('.actions .note'))
      expect(Math.abs(del.y - retry.y)).toBeLessThanOrEqual(1)
      expect(del.x - retry.r).toBeGreaterThanOrEqual(0)
      expect(del.x - retry.r).toBeLessThanOrEqual(16)
      expect(note.y).toBeGreaterThanOrEqual(Math.max(retry.b, del.b) - 1)
      // DOM order says the same: the caption follows the buttons.
      const order = await page.locator('.header .actions').evaluate((el) => {
        const kids = Array.from(el.querySelectorAll('.btn-retry, .btn-delete, .note'))
        return kids.map((k) => (k.classList.contains('btn-retry') ? 'retry' : k.classList.contains('btn-delete') ? 'delete' : 'note'))
      })
      expect(order).toEqual(['retry', 'delete', 'note'])
    })
  }
})

// ---------------------------------------------------------------------------------------------------------
// Items verified false or deferred keep a guard where one is cheap.
// ---------------------------------------------------------------------------------------------------------

test('every route is one explicit column: a wide child cannot stretch the page (Jobs @768, Workflow @1024)', async ({ page }) => {
  for (const [hash, w] of [['/#/jobs?all=1', 768], [`/#/workflows/${JOBS.WORKFLOW_ROOT}`, 1024]] as const) {
    await page.setViewportSize({ width: w, height: 800 })
    await page.goto(hash)
    await expect(page.locator('h1')).toBeVisible()
    await expect(page.locator('[aria-label^="Loading"], tr.skeleton-row, .skeleton-card, .sk-cell, .skeleton-block')).toHaveCount(0)
    expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth), `${hash} @${w}`).toBeLessThanOrEqual(0)
  }
})
