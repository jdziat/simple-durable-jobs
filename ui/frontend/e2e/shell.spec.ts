import { test, expect, type Page } from '@playwright/test'
import { countRpc } from './helpers/rpc'
import { JOBS } from './helpers/seed-data'

// I1 shell: one h1 per route, per-route document.title, labelled nav badges,
// route-change focus management.
const ROUTES: Array<[string, string, string]> = [
  ['/', 'Dashboard', 'Dashboard · Durable Jobs'],
  ['/#/jobs', 'Jobs', 'Jobs · Durable Jobs'],
  ['/#/queues', 'Queues', 'Queues · Durable Jobs'],
  ['/#/scheduled', 'Scheduled', 'Scheduled · Durable Jobs'],
  ['/#/workflows', 'Workflows', 'Workflows · Durable Jobs'],
]

// Seed totals drift as other specs retry and delete jobs, so pin the failed total.
async function routeFailedStats(page: Page, failed: number, pausedQueues = 0) {
  await page.route(url => new URL(url).pathname === '/jobs.v1.JobsService/GetStats', async route => {
    const response = await route.fetch()
    const body = await response.json()
    const message = body.result ?? body
    message.totalFailed = String(failed)
    message.queues = message.queues.map((queue: Record<string, unknown>, index: number) => ({ ...queue, isPaused: index < pausedQueues }))
    const headers = { ...response.headers(), 'content-type': 'application/json' }
    delete headers['content-length']
    await route.fulfill({ status: response.status(), headers, body: JSON.stringify(body) })
  })
}

type StatsMessage = Record<string, unknown> & { queues: Array<Record<string, unknown>> }

// Route GetStats through a mutator; the real response is the base so every
// field the client needs is present.
async function routeStats(page: Page, mutate: (message: StatsMessage) => void) {
  await page.route(url => new URL(url).pathname === '/jobs.v1.JobsService/GetStats', async route => {
    const response = await route.fetch()
    const body = await response.json()
    mutate(body.result ?? body)
    const headers = { ...response.headers(), 'content-type': 'application/json' }
    delete headers['content-length']
    await route.fulfill({ status: response.status(), headers, body: JSON.stringify(body) })
  })
}

// A payload with nothing wrong: workers up, no failures, nothing old pending.
function calm(message: StatsMessage) {
  message.totalFailed = '0'
  message.totalPending = '0'
  message.totalRunning = '0'
  message.totalRetrying = '0'
  message.activeWorkers = 2
  message.queues = message.queues.map(queue => ({ ...queue, failed: '0', pending: '0', isPaused: false, oldestPendingAt: undefined }))
}

test.describe('Shell', () => {
  for (const [url, heading, title] of ROUTES) {
    test(`${heading} has exactly one h1 and its own document title`, async ({ page }) => {
      await page.goto(url)
      await expect(page.getByRole('heading', { level: 1 })).toHaveCount(1)
      await expect(page.getByRole('heading', { level: 1 })).toHaveText(heading)
      await expect(page).toHaveTitle(title)
      await expect(page.locator('main')).toHaveCount(1)
    })
  }

  test('job detail title carries short id, type and status; one h1', async ({ page }) => {
    await page.goto(`/#/jobs/${JOBS.COMPLETED_1}`)
    await expect(page.getByRole('heading', { level: 1 })).toHaveText('GenerateReport')
    await expect(page).toHaveTitle(`Job ${JOBS.COMPLETED_1.slice(0, 8)} · GenerateReport · completed · Durable Jobs`)
    await expect(page.getByRole('heading', { level: 1 })).toHaveCount(1)
  })

  test('breadcrumb trail marks the current page', async ({ page }) => {
    await page.goto(`/#/jobs/${JOBS.COMPLETED_1}`)
    const crumbs = page.getByRole('navigation', { name: 'Breadcrumb' })
    await expect(crumbs.getByRole('link', { name: 'Jobs' })).toHaveAttribute('href', '#/jobs')
    await expect(crumbs.locator('[aria-current="page"]')).toHaveText(JOBS.COMPLETED_1.slice(0, 8))
  })

  test('missing job is titled Not found', async ({ page }) => {
    await page.goto('/#/jobs/00000000-0000-0000-0000-000000000000')
    // A missing id is a quiet page-state (not a red alarm banner): see I4 ledger D6.
    await expect(page.locator('.page-state[data-kind="missing"]')).toBeVisible()
    await expect(page).toHaveTitle('Not found · Durable Jobs')
    await expect(page.getByRole('heading', { level: 1 })).toHaveCount(1)
  })

  test('title follows hash navigation', async ({ page }) => {
    await page.goto('/')
    await page.locator('.nav-links').getByRole('link', { name: 'Queues' }).click()
    await expect(page).toHaveTitle('Queues · Durable Jobs')
  })

  test('route change moves focus to the h1 without scrolling', async ({ page }) => {
    await page.goto('/')
    await page.locator('.nav-links').getByRole('link', { name: 'Queues' }).click()
    await expect(page.getByRole('heading', { level: 1, name: 'Queues' })).toBeFocused()
    expect(await page.evaluate(() => window.scrollY)).toBe(0)
  })

  test('skip link lands on the page title', async ({ page }) => {
    await page.goto('/#/jobs')
    await page.keyboard.press('Tab')
    await expect(page.getByRole('link', { name: 'Skip to content' })).toBeFocused()
    await page.keyboard.press('Enter')
    await expect(page.getByRole('heading', { level: 1, name: 'Jobs' })).toBeFocused()
    // Still on Jobs: the skip link must not route away. (A bare #/jobs may have been rewritten to the triage default.)
    await expect(page).toHaveURL(/#\/jobs(\?(status=attention|all=1))?$/)
  })

  test('failed jobs badge has an accessible name and no dot duplicate', async ({ page }) => {
    await routeFailedStats(page, 7)
    await page.goto('/')
    const jobs = page.locator('.nav-links a[href="#/jobs"]')
    await expect(jobs.locator('[data-badge="danger"]')).toBeVisible()
    await expect(jobs).toHaveAccessibleName('Jobs 7 failed jobs')
    await expect(page.locator('.nav-danger')).toHaveCount(0)
    await expect(page.locator('.paused-glyph')).toHaveCount(0)
  })

  test('paused queues get an explicit labelled badge', async ({ page }) => {
    await routeFailedStats(page, 0, 2)
    await page.goto('/')
    const queues = page.locator('.nav-links a[href="#/queues"]')
    await expect(queues.locator('[data-badge="paused"]')).toBeVisible()
    await expect(queues).toHaveAccessibleName('Queues 2 paused queues')
  })

  test('density toggle says what it is in words, not a pixel figure', async ({ page }) => {
    await page.addInitScript(() => { try { localStorage.removeItem('blackbox-density') } catch {} })
    await page.goto('/')
    const toggle = page.locator('.density-toggle')
    await expect(toggle).toHaveText('Compact')
    await expect(toggle).not.toContainText('px')
    await expect(toggle).toHaveAttribute('title', /Compact rows \(28px\)\. Click for comfortable rows \(40px\)/)
    await expect(toggle).toHaveAccessibleName('Compact row density. Switch to comfortable')
    await toggle.click()
    await expect(toggle).toHaveText('Comfortable')
    await expect(toggle).toHaveAccessibleName('Comfortable row density. Switch to compact')
  })

  test('mobile bar shows visible text labels', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 800 })
    await page.goto('/')
    for (const label of ['Dashboard', 'Jobs', 'Queues', 'Scheduled', 'Workflows']) {
      await expect(page.locator('.nav-links').getByText(label, { exact: true })).toBeVisible()
    }
  })
})

// Status strip, route-load robustness, focus behaviour.
test.describe('Shell status strip', () => {
  test('failed chip links to the failed filter and carries the count in its name', async ({ page }) => {
    await routeFailedStats(page, 7)
    await page.goto('/')
    const chip = page.getByTestId('shell-status').getByRole('link', { name: /^7 failed jobs/ })
    await expect(chip).toHaveAttribute('href', '#/jobs?status=failed')
    await expect(chip).toHaveAccessibleName('7 failed jobs. Show failed jobs')
    await chip.click()
    await expect(page).toHaveURL(/#\/jobs\?status=failed/)
  })

  test('failure-rate chip appears with failures and links to the same filter', async ({ page }) => {
    await routeFailedStats(page, 7)
    await page.goto('/')
    const rate = page.getByTestId('shell-status').locator('[data-chip="failure-rate"]')
    await expect(rate).toHaveAttribute('href', '#/jobs?status=failed')
    await expect(rate).toHaveAccessibleName(/failure rate/)
  })

  test('chips are 44px touch targets at 375 and the badge is a legible pill', async ({ page }) => {
    await routeFailedStats(page, 7)
    await page.setViewportSize({ width: 375, height: 800 })
    await page.goto('/')
    // I6: with several chips the phone bar shows ONE summary chip; the chips themselves are in its details.
    await page.getByTestId('shell-summary').click()
    const chip = page.getByTestId('shell-details').locator('[data-chip="failed"]')
    await expect(chip).toBeVisible()
    const box = (await chip.boundingBox())!
    expect(box.height).toBeGreaterThanOrEqual(44)
    expect(box.width).toBeGreaterThanOrEqual(44)
    const badge = page.locator('.nav-links a[href="#/jobs"] [data-badge="danger"]')
    await expect(page.locator('.nav-links a[href="#/jobs"]')).toHaveAccessibleName(/7 failed jobs/)
    const b = (await badge.boundingBox())!
    expect(b.height).toBeGreaterThanOrEqual(16)
    const tab = (await page.locator('.nav-links a[href="#/jobs"]').boundingBox())!
    expect(b.x + b.width).toBeLessThanOrEqual(tab.x + tab.width)
    expect(await badge.evaluate(el => parseFloat(getComputedStyle(el).fontSize))).toBeGreaterThanOrEqual(12)
  })

  test('density control keeps its visible word inside its accessible name', async ({ page }) => {
    await page.addInitScript(() => { try { localStorage.removeItem('blackbox-density') } catch {} })
    await page.goto('/')
    const toggle = page.locator('.density-toggle')
    await expect(toggle.locator('svg')).toHaveCount(1)
    const visible = (await toggle.innerText()).trim()
    const name = await toggle.getAttribute('aria-label')
    expect(name).toContain(visible)
  })

  test('h1 sits at the same y on every list route; a detail route carries its trail above the title', async ({ page }) => {
    // I5 D4: a list route has no breadcrumb trail, so its title row starts right under the app bar (no dead band);
    // a detail route keeps its fixed trail slot above the title (job-detail-gate pins that slot). The y is shared
    // within each family, and the detail title is always BELOW the list title (the trail is above it).
    const list: number[] = []
    for (const url of ['/', '/#/jobs', '/#/queues', '/#/scheduled', '/#/workflows']) {
      await page.goto(url)
      const h1 = page.getByRole('heading', { level: 1 })
      await expect(h1).toBeVisible()
      list.push(Math.round((await h1.boundingBox())!.y))
    }
    expect(new Set(list).size).toBe(1)
    await page.goto(`/#/jobs/${JOBS.COMPLETED_1}`)
    await expect(page.getByRole('heading', { level: 1 })).toBeVisible()
    const detail = Math.round((await page.getByRole('heading', { level: 1 }).boundingBox())!.y)
    expect(detail).toBeGreaterThan(list[0])
  })
})

const OLD_PENDING_SECONDS = 59 * 60 + 3600

// Strip states are driven by routed GetStats payloads; GetStats is the only
// source (oldest-pending and workers come from the same response).
test.describe('Shell status strip states', () => {
  test('a calm payload shows All clear', async ({ page }) => {
    await routeStats(page, calm)
    await page.goto('/')
    const strip = page.getByTestId('shell-status')
    await expect(strip).toHaveAttribute('data-state', 'calm')
    await expect(strip).toContainText('All clear')
  })

  test('zero workers with a backlog never shows All clear and links to queues', async ({ page }) => {
    await routeStats(page, message => {
      calm(message)
      message.activeWorkers = 0
      message.totalPending = '3'
      message.queues = message.queues.map((queue, index) => (
        index === 0 ? { ...queue, pending: '3', oldestPendingAt: new Date(Date.now() - 120_000).toISOString() } : queue
      ))
    })
    await page.goto('/')
    const chip = page.getByTestId('shell-status').locator('[data-chip="no-workers"]')
    await expect(chip).toHaveText('No workers')
    await expect(chip).toHaveAttribute('href', '#/queues')
    await expect(chip).toHaveAccessibleName(/No active workers, claimable work waiting \(3 pending total\)\. Show queues/)
    await expect(page.getByTestId('shell-status')).not.toContainText('All clear')
  })

  test('zero workers with only unclaimable pending jobs (scheduled for later or in a paused queue) is still All clear', async ({ page }) => {
    await routeStats(page, message => { calm(message); message.activeWorkers = 0; message.totalPending = '3' })
    await page.goto('/')
    await expect(page.getByTestId('shell-status')).toContainText('All clear')
    await expect(page.getByTestId('shell-status').locator('[data-chip="no-workers"]')).toHaveCount(0)
  })

  test('an intentionally paused queue with an old pending job does not raise the oldest-pending chip', async ({ page }) => {
    await routeStats(page, message => {
      calm(message)
      message.queues = message.queues.map((queue, index) => (
        index === 0 ? { ...queue, pending: '2', isPaused: true, oldestPendingAt: new Date(Date.now() - 3_600_000).toISOString() } : queue
      ))
    })
    await page.goto('/')
    await expect(page.getByTestId('shell-status').locator('[data-chip="oldest-pending"]')).toHaveCount(0)
  })

  test('zero workers with nothing to process is still All clear', async ({ page }) => {
    await routeStats(page, message => { calm(message); message.activeWorkers = 0 })
    await page.goto('/')
    await expect(page.getByTestId('shell-status')).toContainText('All clear')
  })

  test('an old oldestPendingAt renders the oldest-pending chip, red past ten minutes', async ({ page }) => {
    await routeStats(page, message => {
      calm(message)
      message.totalPending = '2'
      message.queues = message.queues.map((queue, index) => (
        index === 0 ? { ...queue, pending: '2', oldestPendingAt: new Date(Date.now() - OLD_PENDING_SECONDS * 1000).toISOString() } : queue
      ))
    })
    await page.goto('/')
    const chip = page.getByTestId('shell-status').locator('[data-chip="oldest-pending"]')
    await expect(chip).toContainText(/oldest pending 1h5\dm/)
    await expect(chip).toHaveAttribute('href', '#/queues')
    await expect(chip).toHaveClass(/danger/)
    await expect(page.getByTestId('shell-status')).not.toContainText('All clear')
  })

  test('between two and ten minutes the same chip is amber', async ({ page }) => {
    await routeStats(page, message => {
      calm(message)
      message.totalPending = '1'
      message.queues = message.queues.map((queue, index) => (
        index === 0 ? { ...queue, pending: '1', oldestPendingAt: new Date(Date.now() - 300_000).toISOString() } : queue
      ))
    })
    await page.goto('/')
    await expect(page.getByTestId('shell-status').locator('[data-chip="oldest-pending"]')).toHaveClass(/warn/)
  })

  test('oldest pending comes from GetStats alone: no ListQueues call from the poll', async ({ page }) => {
    const rpcs: string[] = []
    page.on('request', request => { const path = new URL(request.url()).pathname; if (path.startsWith('/jobs.v1.JobsService/')) rpcs.push(path.split('/').pop()!) })
    await routeStats(page, calm)
    await page.goto('/#/scheduled')
    await expect(page.getByTestId('shell-status')).toContainText('All clear')
    expect(rpcs).toContain('GetStats')
    expect(rpcs).not.toContain('ListQueues')
  })

  test('after a failed poll the strip shows ONE Stale chip (no problem chips, last-known figures in its title) and never says All clear', async ({ page }) => {
    let calls = 0
    await page.route(url => new URL(url).pathname === '/jobs.v1.JobsService/GetStats', async route => {
      calls += 1
      if (calls === 1) {
        const response = await route.fetch()
        const body = await response.json()
        const message = body.result ?? body
        calm(message)
        message.totalFailed = '7'
        const headers = { ...response.headers(), 'content-type': 'application/json' }
        delete headers['content-length']
        await route.fulfill({ status: 200, headers, body: JSON.stringify(body) })
        return
      }
      await route.fulfill({ status: 500, contentType: 'application/json', body: JSON.stringify({ code: 'internal', message: 'boom' }) })
    })
    await page.goto('/')
    const strip = page.getByTestId('shell-status')
    await expect(strip).toHaveAttribute('data-state', 'attention')
    await expect(strip.locator('[data-chip="failed"]')).toHaveAccessibleName('7 failed jobs. Show failed jobs')
    // The next 5s poll fails.
    await expect(strip).toHaveAttribute('data-state', 'stale', { timeout: 15_000 })
    // I5 D2: stale is ONE compact chip ("Stale 8s"), not the last-known chips plus a sentence, so nothing
    // in the header can be clipped or mistaken for current; the page's own banner carries the sentence.
    const stale = page.getByTestId('shell-stale')
    await expect(stale).toHaveText(/^\s*Stale \d+s\s*$/)
    await expect(stale).toHaveAccessibleName(/Data stale, last update \d+s ago/)
    await expect(strip).not.toContainText('All clear')
    await expect(stale).toHaveClass(/stale/)
    await expect(stale).toHaveCSS('border-top-style', 'dashed')
    await expect(stale).toHaveAttribute('title', /Last-known: 7 failed/)
    await expect(strip.locator('a.chip')).toHaveCount(0)
  })

  test('a calm last snapshot followed by errors is stale, not All clear', async ({ page }) => {
    let calls = 0
    await page.route(url => new URL(url).pathname === '/jobs.v1.JobsService/GetStats', async route => {
      calls += 1
      if (calls === 1) {
        const response = await route.fetch()
        const body = await response.json()
        calm(body.result ?? body)
        const headers = { ...response.headers(), 'content-type': 'application/json' }
        delete headers['content-length']
        await route.fulfill({ status: 200, headers, body: JSON.stringify(body) })
        return
      }
      await route.fulfill({ status: 500, contentType: 'application/json', body: JSON.stringify({ code: 'internal', message: 'boom' }) })
    })
    await page.goto('/')
    const strip = page.getByTestId('shell-status')
    await expect(strip).toContainText('All clear')
    await expect(strip).toHaveAttribute('data-state', 'stale', { timeout: 15_000 })
    await expect(strip).not.toContainText('All clear')
    await expect(page.getByTestId('shell-stale')).toBeVisible()
  })

  test('stats that never loaded render no strip and no All clear', async ({ page }) => {
    await page.route(url => new URL(url).pathname === '/jobs.v1.JobsService/GetStats', route => (
      route.fulfill({ status: 500, contentType: 'application/json', body: JSON.stringify({ code: 'internal', message: 'boom' }) })
    ))
    await page.goto('/')
    await expect(page.getByRole('heading', { level: 1 })).toBeVisible()
    await expect(page.getByTestId('shell-status')).toHaveCount(0)
    await expect(page.getByText('All clear')).toHaveCount(0)
  })

  test('failure-rate chip title says what it measures', async ({ page }) => {
    await routeFailedStats(page, 7)
    await page.goto('/')
    await expect(page.getByTestId('shell-status').locator('[data-chip="failure-rate"]')).toHaveAttribute('title', /^Lifetime failed \/ total: 7 of \d+ finished jobs/)
  })

  test('at 375 chips keep their words, stay 44px tall, and the wordmark is the DJ mark', async ({ page }) => {
    await routeStats(page, message => {
      calm(message)
      message.activeWorkers = 0
      message.totalPending = '2'
      message.totalFailed = '7'
      message.totalCompleted = '12'
      message.queues = message.queues.map((queue, index) => (
        index === 0 ? { ...queue, pending: '2', oldestPendingAt: new Date(Date.now() - OLD_PENDING_SECONDS * 1000).toISOString() } : queue
      ))
    })
    await page.setViewportSize({ width: 375, height: 800 })
    await page.goto('/')
    // I6: four problems are ONE summary chip in the one-row bar; opening it lists them, with their words, as 44px links.
    await expect(page.getByTestId('shell-summary')).toContainText('No workers')
    await expect(page.getByTestId('shell-summary')).toContainText('+3')
    await page.getByTestId('shell-summary').click()
    const strip = page.getByTestId('shell-details')
    await expect(strip.locator('[data-chip="no-workers"]')).toHaveText(/^\s*No workers\s*$/)
    await expect(strip.locator('[data-chip="failed"]')).toHaveText(/^\s*7 failed\s*$/)
    await expect(strip.locator('[data-chip="failure-rate"]')).toHaveText(/^\s*\d+\.\d+% lifetime\s*$/)
    await expect(strip.locator('[data-chip="oldest-pending"]')).toHaveText(/^\s*oldest 1h5\dm\s*$/)
    for (const chip of await strip.locator('a.chip').all()) {
      const box = (await chip.boundingBox())!
      expect(box.height).toBeGreaterThanOrEqual(44)
      expect(box.width).toBeGreaterThanOrEqual(44)
      expect(box.x + box.width).toBeLessThanOrEqual(375)
    }
    await expect(page.locator('.app-mark')).toHaveText('DJ')
    await expect(page.locator('.app-mark')).toBeVisible()
    await expect(page.locator('.app-full')).toBeHidden()
    await expect(page.locator('.clock')).toBeHidden()
    expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)).toBeLessThanOrEqual(0)
  })

  test('at 1280 the full wordmark shows and the mark does not', async ({ page }) => {
    await page.goto('/')
    await expect(page.locator('.app-full')).toBeVisible()
    await expect(page.locator('.app-mark')).toBeHidden()
  })
})

test.describe('Document title after detail routes', () => {
  test('no workflow-detail title survives navigation to the list routes', async ({ page }) => {
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(page).toHaveTitle(/^Workflow /)
    for (const [name, title] of [['Queues', 'Queues · Durable Jobs'], ['Scheduled', 'Scheduled · Durable Jobs'], ['Workflows', 'Workflows · Durable Jobs']]) {
      await page.locator('.nav-links').getByRole('link', { name }).click()
      await expect(page).toHaveTitle(title)
      // The title must stay put after a poll as well. Count GetStats requests from HERE (after the click took effect): a
      // request already in flight before it cannot satisfy the wait, only one STARTED afterwards can.
      const polls = countRpc(page, 'GetStats')
      await expect.poll(() => polls.count, { timeout: 10_000 }).toBeGreaterThanOrEqual(1)
      await expect(page).toHaveTitle(title)
    }
  })
})

test.describe('Shell robustness', () => {
  test('a malformed escape in the hash renders without a page error', async ({ page }) => {
    const errors: string[] = []
    page.on('pageerror', e => errors.push(e.message))
    await page.goto('/#/jobs/%')
    await expect(page.getByRole('heading', { level: 1 })).toHaveCount(1)
    await expect(page).toHaveTitle(/Durable Jobs$/)
    await page.goto('/#/jobs?status=%E0%A4%A')
    await expect(page.getByRole('heading', { level: 1, name: 'Jobs' })).toBeVisible()
    expect(errors).toEqual([])
  })

  test('typing in the Jobs search keeps focus through the debounced hash write', async ({ page }) => {
    await page.goto('/#/jobs')
    const search = page.getByRole('searchbox').first()
    await search.click()
    await search.pressSequentially('abc')
    await expect(page).toHaveURL(/[?&]q=abc/)
    await expect(search).toBeFocused()
    await expect(page.getByRole('heading', { level: 1 })).not.toBeFocused()
  })

  test('the component gallery never shows the dashboard under its title', async ({ page }) => {
    await page.goto('/#/')
    await page.route(/ComponentsDev/, async route => {
      await new Promise(resolve => setTimeout(resolve, 400))
      await route.continue()
    })
    await page.evaluate(() => { window.location.hash = '#/components' })
    await expect(page).toHaveTitle('Component gallery · Durable Jobs')
    await expect(page.getByRole('heading', { level: 1, name: 'Dashboard' })).toHaveCount(0)
    await expect(page.getByRole('heading', { level: 1, name: 'Component gallery' })).toBeVisible()
    await expect(page.getByRole('heading', { level: 1, name: 'Component gallery' })).toBeFocused()
  })
})
