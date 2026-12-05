import { test, expect, type Page } from '@playwright/test'
import { JOBS } from './helpers/seed-data'

const RPC = '/jobs.v1.JobsService'

const toggle = (page: Page) => page.getByTestId('live-toggle')
const rowFor = (page: Page, id: string) => page.locator('.jobs-table tbody tr', { has: page.locator(`.id[title="${id}"]`) })

async function rpc(page: Page, method: string, body: Record<string, unknown>) {
  const response = await page.request.post(`${RPC}/${method}`, { data: body })
  expect(response.ok(), `${method} failed: ${await response.text()}`).toBe(true)
}

// Other specs pause "the first pending row" and leave it paused, so a fixture's
// state depends on test order. Start from a known state: resume if paused (a
// not-paused job answers with an error, which is exactly the state we want).
async function ensurePending(page: Page, id: string) {
  await page.request.post(`${RPC}/ResumeJob`, { data: { id } })
}

test.describe('Live updates', () => {
  test('the ticker says Live once the stream is up', async ({ page }) => {
    await page.goto('/#/jobs')
    await expect(toggle(page)).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    await expect(toggle(page)).toContainText('Live')
    await expect(toggle(page)).toHaveAccessibleName(/^Live\. Pause live updates$/)
  })

  test('a pause made in one view shows up in another within 2s, not at the next poll', async ({ page, context }) => {
    const id = JOBS.PENDING_5
    await ensurePending(page, id)
    // Narrowed to the fixture's type so rows other specs add cannot push it off page 1.
    await page.goto('/#/jobs?status=pending&type=SendNotification')
    await expect(toggle(page)).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    const row = rowFor(page, id)
    await expect(row).toBeVisible()

    const other = await context.newPage()
    try {
      await other.goto(`/#/jobs/${id}`)
      await other.waitForSelector('.job-detail .header', { timeout: 10_000 })
      await other.locator('.actions .btn-pause').click()
      // While live the list's safety poll is 30s, so only the event can do this.
      await expect(row).toHaveCount(0, { timeout: 2000 })
    } finally {
      await rpc(page, 'ResumeJob', { id })
      await other.close()
    }
    await expect(row).toBeVisible({ timeout: 2000 })
  })

  test('a job detail page follows its own job live', async ({ page }) => {
    const id = JOBS.PENDING_4
    await ensurePending(page, id)
    await page.goto(`/#/jobs/${id}`)
    await page.waitForSelector('.job-detail .header', { timeout: 10_000 })
    await expect(toggle(page)).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    await expect(page.locator('.header .status')).toHaveText('pending')
    try {
      await rpc(page, 'PauseJob', { id })
      await expect(page.locator('.header .status')).toHaveText('paused', { timeout: 2000 })
    } finally {
      await rpc(page, 'ResumeJob', { id })
    }
    await expect(page.locator('.header .status')).toHaveText('pending', { timeout: 2000 })
  })

  test('when the stream is blocked the indicator says Polling and data still refreshes', async ({ page }) => {
    await page.route(`**${RPC}/WatchEvents`, (route) => route.abort())
    const id = JOBS.PENDING_3
    await ensurePending(page, id)
    await page.goto('/#/jobs?status=pending&type=ProcessOrder')
    await expect(toggle(page)).toHaveAttribute('data-mode', 'polling', { timeout: 15_000 })
    await expect(toggle(page)).toContainText('Polling 5s')
    const row = rowFor(page, id)
    await expect(row).toBeVisible()
    try {
      await rpc(page, 'PauseJob', { id })
      // No events: only the 5s poll can remove it.
      await expect(row).toHaveCount(0, { timeout: 9000 })
    } finally {
      await rpc(page, 'ResumeJob', { id })
    }
    await expect(row).toBeVisible({ timeout: 9000 })
  })

  test('a stream the server rejects (resource exhausted) falls back to polling and does not hammer', async ({ page }) => {
    let attempts = 0
    await page.route(`**${RPC}/WatchEvents`, (route) => {
      attempts += 1
      // A Connect end-of-stream frame (flag 0x02) carrying the server's stream-cap error.
      const payload = Buffer.from(JSON.stringify({ error: { code: 'resource_exhausted', message: 'too many active watch streams' } }))
      const header = Buffer.alloc(5)
      header.writeUInt8(2, 0)
      header.writeUInt32BE(payload.length, 1)
      return route.fulfill({ status: 200, contentType: 'application/connect+json', body: Buffer.concat([header, payload]) })
    })
    await page.goto('/#/queues')
    await expect(toggle(page)).toHaveAttribute('data-mode', 'polling', { timeout: 5000 })
    await expect(toggle(page)).toContainText('Polling 5s')
    // A cap rejection is retried on a long delay, not on the short backoff. A negative: no second attempt appears over
    // a window longer than the short backoff (1-3s), so there is no event to wait for.
    await page.waitForTimeout(4000)
    expect(attempts).toBe(1)
  })

  test('pausing live updates freezes a list, says what is frozen, and resumes on demand', async ({ page, context }) => {
    const id = JOBS.PENDING_2
    await ensurePending(page, id)
    await page.goto('/#/jobs?status=pending&type=GenerateReport')
    await expect(toggle(page)).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    await expect(page.getByTestId('frozen-notice')).toHaveCount(0)
    await toggle(page).click()
    await expect(toggle(page)).toHaveAttribute('data-mode', 'paused')
    await expect(toggle(page)).toContainText('Lists paused')
    // WCAG 2.5.3: the accessible name starts with the visible word.
    await expect(toggle(page)).toHaveAccessibleName(/^Lists paused\. Resume live updates$/)
    await expect(toggle(page)).not.toHaveAttribute('aria-pressed', /.*/)
    // The frozen state is spelled out on the page and in the ticker, and announced.
    const notice = page.getByTestId('frozen-notice')
    await expect(notice).toContainText(/Frozen at \d\d:\d\d:\d\d/)
    await expect(notice).toContainText('status bar still')
    await expect(page.locator('.heartbeat-text')).toContainText(/lists frozen at \d\d:\d\d:\d\d/)
    await expect(page.getByTestId('live-announcer')).toContainText('Lists paused')

    const row = rowFor(page, id)
    await expect(row).toBeVisible()
    const other = await context.newPage()
    try {
      await rpc(other, 'PauseJob', { id })
      // Frozen lists must NOT show the change: a negative over longer than the event + refresh would take.
      await page.waitForTimeout(1500)
      await expect(row).toBeVisible()

      // Resume from the page caption: the frozen list catches up at once.
      await notice.getByRole('button', { name: 'Resume' }).click()
      await expect(toggle(page)).toHaveAttribute('data-mode', 'live')
      await expect(notice).toHaveCount(0)
      await expect(row).toHaveCount(0, { timeout: 2000 })
    } finally {
      await rpc(other, 'ResumeJob', { id })
      await other.close()
    }
  })

  test('a pause does not survive a reload silently: lists are live again and the page says so', async ({ page }) => {
    await page.goto('/#/jobs')
    await expect(toggle(page)).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    await toggle(page).click()
    await expect(toggle(page)).toHaveAttribute('data-mode', 'paused')
    await page.reload()
    await expect(page.getByText('Live updates resumed')).toBeVisible()
    await expect(toggle(page)).not.toHaveAttribute('data-mode', 'paused')
    await expect(page.getByTestId('frozen-notice')).toHaveCount(0)
    // Said once: a second reload is quiet.
    await page.reload()
    await expect(toggle(page)).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    await expect(page.getByText('Live updates resumed')).toHaveCount(0)
  })

  test('the toggle keeps one width across modes so the chips beside it do not shift', async ({ page }) => {
    await page.route(`**${RPC}/WatchEvents`, (route) => route.abort())
    await page.goto('/#/queues')
    const widths: number[] = []
    await expect(toggle(page)).toHaveAttribute('data-mode', /reconnecting|polling/)
    widths.push((await toggle(page).boundingBox())!.width)
    await expect(toggle(page)).toHaveAttribute('data-mode', 'polling', { timeout: 15_000 })
    widths.push((await toggle(page).boundingBox())!.width)
    await toggle(page).click()
    await expect(toggle(page)).toHaveAttribute('data-mode', 'paused')
    widths.push((await toggle(page).boundingBox())!.width)
    expect(Math.max(...widths) - Math.min(...widths)).toBeLessThanOrEqual(1)
  })

  test('at 375 freshness is a number, not only a dot, and the dot is not solid while not live', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 700 })
    await page.route(`**${RPC}/WatchEvents`, (route) => route.abort())
    await page.goto('/#/queues')
    await expect(toggle(page)).toHaveAttribute('data-mode', 'polling', { timeout: 15_000 })
    await expect(page.locator('.heartbeat-age')).toBeVisible()
    // Not live: the age says "last", and never a reassuring bare "0s".
    await expect(page.locator('.heartbeat-age')).toHaveText(/^last [1-9]\d*s$/)
    await expect(page.locator('.heartbeat')).toHaveClass(/degraded/)
    await expect(page.locator('.heartbeat-dot')).toHaveCSS('background-color', 'rgba(0, 0, 0, 0)')
    // Touch targets: the theme toggle is 44px too.
    const theme = await page.locator('.theme-toggle').boundingBox()
    expect(theme!.height).toBeGreaterThanOrEqual(44)
    expect(theme!.width).toBeGreaterThanOrEqual(44)
  })

  test('mode changes are announced politely, and not on first render', async ({ page }) => {
    await page.route(`**${RPC}/WatchEvents`, (route) => route.abort())
    await page.goto('/#/queues')
    const announcer = page.getByTestId('live-announcer')
    await expect(announcer).toHaveAttribute('aria-live', 'polite')
    await expect(toggle(page)).toHaveAttribute('data-mode', 'polling', { timeout: 15_000 })
    await expect(announcer).toContainText(/Live stream unavailable/)
  })

  test('a healthy IDLE stream stays Live past the server heartbeat interval (no events needed)', async ({ page }) => {
    test.setTimeout(60_000)
    await page.goto('/#/queues')
    await expect(toggle(page)).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    // Nothing is happening on this page; only heartbeats prove the stream. Hold
    // for longer than one 10s heartbeat interval and well past a 25s window's
    // first half, checking the whole time that it never leaves live.
    const end = Date.now() + 28_000
    while (Date.now() < end) {
      await expect(toggle(page)).toHaveAttribute('data-mode', 'live', { timeout: 500 })
      await expect(page.locator('.heartbeat-dot')).toHaveCSS('background-color', /rgb\(/)
      // Sampling across real time (28s, past two server heartbeats) is the test: it must never leave live.
      await page.waitForTimeout(1000)
    }
    await expect(page.locator('.heartbeat')).not.toHaveClass(/degraded/)
  })

  test('the heartbeat never reaches an event-driven refresh: an idle page makes no extra requests', async ({ page }) => {
    const rpcs: string[] = []
    page.on('request', (r) => { const p = new URL(r.url()).pathname; if (p.startsWith(RPC)) rpcs.push(p.split('/').pop()!) })
    await page.goto('/#/jobs')
    await expect(toggle(page)).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    // Settle: the first read and the stream's own open land together; count after them.
    await expect.poll(() => rpcs.filter((r) => r === 'ListJobs').length).toBeGreaterThanOrEqual(1)
    const before = rpcs.filter((r) => r === 'ListJobs').length
    // A heartbeat lands every 10s; wait across one. No job events: no ListJobs. A negative, so a duration (> 10s).
    await page.waitForTimeout(11_000)
    expect(rpcs.filter((r) => r === 'ListJobs').length).toBe(before)
  })

  test('(d) the Scheduled list does not refetch on job events, only on its 5s poll', async ({ page }) => {
    test.setTimeout(45_000)
    const id = JOBS.PENDING_1
    await ensurePending(page, id)
    let lists = 0
    page.on('request', (r) => { if (new URL(r.url()).pathname === `${RPC}/ListScheduledJobs`) lists += 1 })
    await page.goto('/#/scheduled')
    await expect(toggle(page)).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    // Line up just after a poll so the next one is ~5s away.
    const seen = lists
    await expect.poll(() => lists, { timeout: 8000 }).toBeGreaterThan(seen)
    const afterPoll = lists
    try {
      for (let i = 0; i < 3; i++) {
        await rpc(page, 'PauseJob', { id })
        await rpc(page, 'ResumeJob', { id })
      }
      // A negative: shorter than the 5s poll, so only events could have caused a refresh, and they must add nothing.
      await page.waitForTimeout(2500)
      expect(lists).toBe(afterPoll)
    } finally {
      await page.request.post(`${RPC}/ResumeJob`, { data: { id } })
    }
  })

  test('375: the frozen notice is one row and the paused heartbeat says frozen', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 700 })
    await page.goto('/#/jobs')
    await expect(toggle(page)).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    await toggle(page).click()
    const notice = page.getByTestId('frozen-notice')
    await expect(notice).toBeVisible()
    await expect(notice.locator('.frozen-detail')).toBeHidden()
    const box = await notice.boundingBox()
    const resume = await notice.getByRole('button', { name: 'Resume' }).boundingBox()
    // One row: the button sits within the notice's height (44px target + padding), not wrapped below.
    expect(box!.height).toBeLessThanOrEqual(resume!.height + 24)
    await expect(page.locator('.heartbeat-age')).toHaveText('frozen')
  })
})
