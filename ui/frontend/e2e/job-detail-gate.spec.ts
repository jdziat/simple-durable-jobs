import { test, expect, type Page } from '@playwright/test'
import { JOBS } from './helpers/seed-data'
import { b64, countRpc, noLiveStream, rewriteRpc, SERVICE } from './helpers/rpc'

// I4 gate fixes (CTO C1, C2, stale page, double click; design D1-D13). Read-only against
// the seeded data: every mutation is stubbed, so spec order does not matter.

const jobUrl = (id: string) => `/#/jobs/${id}`
const wfUrl = (id: string) => `/#/workflows/${id}`
const isJob = (id: string) => (request: Record<string, any>) => request.id === id
const items = (page: Page) => page.getByRole('treeitem')
const bytesB64 = (bytes: number[]) => Buffer.from(bytes).toString('base64')

async function y(page: Page, selector: string) {
  return (await page.locator(selector).first().boundingBox())!.y
}

test.describe('C1: Copy gives the original, not the re-serialised text', () => {
  test('a number JSON.parse cannot hold is copied exactly and the display says it was re-formatted', async ({ page, context }) => {
    await context.grantPermissions(['clipboard-read', 'clipboard-write'])
    const raw = '{"id":12345678901234567890}'
    await rewriteRpc(page, 'GetJob', (m) => { m.job.args = b64(raw) }, isJob(JOBS.COMPLETED_2))
    await page.goto(jobUrl(JOBS.COMPLETED_2))
    const box = page.locator('.args-box')
    await expect(box.getByRole('note')).toContainText('Shown re-formatted; copy gives the original')
    await expect(box.locator('pre')).toContainText('12345678901234567000')
    await box.getByRole('button', { name: 'Copy arguments' }).click()
    await expect.poll(() => page.evaluate(() => navigator.clipboard.readText())).toBe(raw)
  })

  test('a repeated key is flagged and the copy keeps both', async ({ page, context }) => {
    await context.grantPermissions(['clipboard-read', 'clipboard-write'])
    const raw = '{"a":1,"a":2}'
    await rewriteRpc(page, 'GetJob', (m) => { m.job.args = b64(raw) }, isJob(JOBS.COMPLETED_2))
    await page.goto(jobUrl(JOBS.COMPLETED_2))
    await expect(page.locator('.args-box').getByRole('note')).toContainText('repeated key')
    await page.locator('.args-box').getByRole('button', { name: 'Copy arguments' }).click()
    await expect.poll(() => page.evaluate(() => navigator.clipboard.readText())).toBe(raw)
  })

  test('plain JSON shows no re-formatting notice', async ({ page }) => {
    await page.goto(jobUrl(JOBS.PENDING_1))
    await expect(page.locator('.args-box pre')).toContainText('example.com')
    await expect(page.locator('.args-box').getByRole('note')).toHaveCount(0)
  })

  test('bytes that are not valid UTF-8 get their own state, and copy gives base64 of the exact bytes', async ({ page, context }) => {
    await context.grantPermissions(['clipboard-read', 'clipboard-write'])
    const bytes = [0x7b, 0x22, 0x61, 0x22, 0x3a, 0x22, 0xff, 0x22, 0x7d]
    await rewriteRpc(page, 'GetJob', (m) => { m.job.args = bytesB64(bytes) }, isJob(JOBS.COMPLETED_2))
    await page.goto(jobUrl(JOBS.COMPLETED_2))
    const box = page.locator('.args-box')
    await expect(box.getByRole('note')).toContainText('Not valid UTF-8 (9 bytes). Copy gives base64.')
    await expect(box.locator('pre')).not.toContainText('\uFFFD')
    await box.getByRole('button', { name: 'Copy arguments as base64' }).click()
    await expect.poll(() => page.evaluate(() => navigator.clipboard.readText())).toBe(bytesB64(bytes))
  })
})

test.describe('C2: the workflow delete does not claim a total it does not know', () => {
  test('a truncated tree says "at least N child jobs (the list is cut short)"', async ({ page }) => {
    await rewriteRpc(page, 'GetWorkflow', (m) => { m.truncated = true })
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    await page.getByRole('button', { name: 'Delete workflow' }).click()
    const dialog = page.getByRole('dialog')
    await expect(dialog).toContainText('at least 3 child jobs (the list is cut short)')
    await expect(dialog).not.toContainText('its 3 child jobs')
  })
})

test.describe('a transient failure does not replace a good page', () => {
  test('after one failed refresh the job stays on screen, flagged with how old it is', async ({ page }) => {
    await noLiveStream(page)
    let calls = 0
    await page.route((u) => new URL(u).pathname === `${SERVICE}GetJob`, async (route) => {
      calls++
      if (calls === 1) return route.continue()
      return route.fulfill({ status: 503, contentType: 'application/json', body: JSON.stringify({ code: 'unavailable', message: 'blip' }) })
    })
    await page.goto(jobUrl(JOBS.RUNNING_1))
    await expect(page.locator('.header .status')).toHaveText('running')
    const h1Before = await y(page, 'h1')
    const lifeBefore = await y(page, '.timestamps')
    const stale = page.getByTestId('job-stale')
    await expect(stale).toBeVisible({ timeout: 9000 })
    await expect(stale).toContainText('Stale')
    await expect(stale).toContainText('last good read')
    await expect(stale.getByRole('button', { name: 'Reload', exact: true })).toBeVisible()
    // "Retry" means one thing on this page: the job action. A running job has none.
    await expect(page.getByRole('button', { name: 'Retry' })).toHaveCount(0)
    // The strip is the durable state: no toast, and never a raw "[unavailable]" code anywhere.
    await expect(page.locator('.toast-err')).toHaveCount(0)
    await expect(page.locator('body')).not.toContainText('[unavailable]')
    // It lives in the header's reserved slot: nothing below it moved.
    expect(await y(page, 'h1')).toBe(h1Before)
    expect(await y(page, '.timestamps')).toBe(lifeBefore)
    await expect(page.locator('.header .status')).toHaveText('running')
    await expect(page.locator('.page-state')).toHaveCount(0)
    await expect(page.locator('.timestamps')).toBeVisible()
  })
})

test.describe('one request per click', () => {
  async function slow(page: Page, rpc: string) {
    const calls = countRpc(page, rpc)
    let answered = 0
    await page.route((u) => new URL(u).pathname === `${SERVICE}${rpc}`, async (route) => {
      await new Promise((r) => setTimeout(r, 600))
      await route.fulfill({ status: 200, contentType: 'application/json', body: '{}' })
      answered += 1
    })
    // `answered` is the state to wait on: a duplicate would have been SENT in the same tick (so already counted) and
    // is answered together with the first, so once something has been answered the count is final.
    return { get count() { return calls.count }, get answered() { return answered } }
  }

  // Two clicks in ONE task: Svelte has not re-rendered (so the button is not yet disabled) between them.
  // Only the controller's own guard can stop the second one.
  const twiceInOneTick = (page: Page, selector: string) =>
    page.evaluate((sel) => { const b = document.querySelector(sel) as HTMLButtonElement; b.click(); b.click() }, selector)

  test('a Retry clicked twice in the same tick sends one request', async ({ page }) => {
    const calls = await slow(page, 'RetryJob')
    await page.goto(jobUrl(JOBS.FAILED_4))
    await expect(page.locator('.actions .btn-retry')).toBeEnabled()
    await twiceInOneTick(page, '.actions .btn-retry')
    await expect.poll(() => calls.answered).toBeGreaterThanOrEqual(1)
    expect(calls.count).toBe(1)
  })

  test('a Pause clicked twice in the same tick sends one request', async ({ page }) => {
    const calls = await slow(page, 'PauseJob')
    await page.goto(jobUrl(JOBS.RUNNING_1))
    await expect(page.locator('.actions .btn-pause')).toBeEnabled()
    await twiceInOneTick(page, '.actions .btn-pause')
    await expect.poll(() => calls.answered).toBeGreaterThanOrEqual(1)
    expect(calls.count).toBe(1)
  })

  test('while a request is out the whole bar is disabled, so a later click has nothing to press', async ({ page }) => {
    await slow(page, 'RetryJob')
    await page.goto(jobUrl(JOBS.FAILED_4))
    await page.locator('.actions .btn-retry').click()
    await expect(page.locator('.actions .btn-retry')).toBeDisabled()
    await expect(page.locator('.actions .btn-delete')).toBeDisabled()
  })
})

test.describe('D1: the axis does not lie', () => {
  test('a running bar that is cut short carries a break and prints its real elapsed time', async ({ page }) => {
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    await expect(items(page)).toHaveCount(5)
    expect(await page.locator('[role=tree] .break-marker').count()).toBeGreaterThanOrEqual(2)
    const labels = await page.locator('[role=tree] .ongoing-label').allTextContents()
    expect(labels.length).toBeGreaterThanOrEqual(2)
    for (const text of labels) expect(text).toMatch(/^\d+h \d+m elapsed$/)
    await expect(page.getByRole('note').filter({ hasText: 'Scale: finished jobs only. A slanted break marks a running job cut short' })).toBeVisible()
    // The legend carries the same mark the bars wear.
    await expect(page.getByTestId('legend-break')).toContainText('cut short, not to scale')
    await expect(page.getByTestId('legend-break').locator('svg.break-mark')).toHaveCount(1)
  })

  test('no bar is labelled with a duration its length contradicts: a bar that prints its own time is not cut', async ({ page }) => {
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    await expect(items(page)).toHaveCount(5)
    // The finished 15s bar prints "15.0s" inside itself and is the longest bar on a 15s axis.
    const widths = await page.locator('[role=tree] .bar').evaluateAll((els) => els.map((e) => ({ cls: e.getAttribute('class') ?? '', w: e.getBoundingClientRect().width })))
    const done = widths.find((b) => b.cls.includes('bar-completed'))!
    for (const b of widths.filter((x) => x.cls.includes('bar-running'))) expect(b.w).toBeLessThan(done.w / 2)
  })

  test('at 375 the list says the same thing: a break, the word "elapsed", and the scale note', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 812 })
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    await expect(items(page)).toHaveCount(5)
    expect(await page.locator('[role=tree] .break').count()).toBeGreaterThanOrEqual(2)
    await expect(page.locator('[role=tree] .dur').filter({ hasText: 'elapsed' }).first()).toBeVisible()
    await expect(page.getByRole('note').filter({ hasText: 'Scale: finished jobs only' })).toBeVisible()
  })
})

test.describe('D2: a failed job is the loudest row, and its marker is whole', () => {
  async function withFailed(page: Page) {
    await rewriteRpc(page, 'GetWorkflow', (m) => { m.children[2].status = 'failed'; m.children[2].lastError = 'boom' })
  }

  test('the marker on the track is the same triangle as in the row and is not clipped by the card edge', async ({ page }) => {
    await withFailed(page)
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    const failed = page.locator('[role=treeitem].row-failed')
    await expect(failed).toHaveCount(1)
    await expect(failed.locator('.marker-triangle')).toHaveCount(1)
    await expect(failed.locator('.label-gutter svg.glyph')).toHaveCount(1)
    const marker = (await failed.locator('.marker-triangle').boundingBox())!
    const chart = (await page.locator('.waterfall-chart').boundingBox())!
    const track = (await failed.locator('.timeline').boundingBox())!
    expect(marker.x + marker.width).toBeLessThanOrEqual(chart.x + chart.width)
    expect(marker.x).toBeGreaterThanOrEqual(chart.x)
    // B4: no start time means no time position: it sits at the LEFT of the track, with its label.
    expect(marker.x - track.x).toBeLessThan(40)
    await expect(failed.locator('.no-start')).toHaveText('no start time')
    // A pending job keeps its own, different, shape.
    await expect(page.locator('[role=treeitem]:not(.row-failed) .marker-triangle')).toHaveCount(0)
  })

  test('the failed row has its own wash and edge that no other row has', async ({ page }) => {
    await withFailed(page)
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    const failed = page.locator('[role=treeitem].row-failed')
    const other = page.locator('[role=treeitem]:not(.row-failed)').nth(1)
    const bg = (l: ReturnType<Page['locator']>) => l.evaluate((el) => getComputedStyle(el).backgroundColor)
    expect(await bg(failed)).not.toBe(await bg(other))
    expect(await failed.locator('.label-gutter').evaluate((el) => getComputedStyle(el).boxShadow)).not.toBe('none')
  })
})

test.describe('D3: each fact once, one label style', () => {
  test('the id appears once (the header), the queue and the tenant once (Metadata)', async ({ page }) => {
    await page.goto(jobUrl(JOBS.DEADLETTERED_ACME_2))
    await expect(page.locator('.job-detail .header')).toBeVisible()
    await expect(page.getByText(JOBS.DEADLETTERED_ACME_2, { exact: true })).toHaveCount(1)
    await expect(page.locator('.job-detail').getByText('acme', { exact: true })).toHaveCount(1)
    await expect(page.locator('.job-detail').getByText('default', { exact: true })).toHaveCount(1)
  })

  test('a failed job ends in "Failed", not "Completed"', async ({ page }) => {
    await page.goto(jobUrl(JOBS.FAILED_4))
    await expect(page.locator('.timestamps')).toContainText('Failed')
    await expect(page.locator('.timestamps')).not.toContainText('Completed')
  })

  test('a running job reads "Running for ...", with the state word as plain text, not a link-blue word', async ({ page }) => {
    await page.addInitScript(() => localStorage.setItem('blackbox-theme', 'dark'))
    await page.goto(jobUrl(JOBS.RUNNING_1))
    // A real space (not a collapsed one) between the state word and "for": "Running for 5m24s", never "Runningfor".
    expect(await page.locator('.timestamps .end .value').innerText()).toMatch(/^Running\s+for\s+\d/)
    const color = await page.locator('.running-indicator').evaluate((el) => getComputedStyle(el).color)
    expect(color).not.toBe('rgb(91, 157, 255)')
    expect(color).toBe('rgb(230, 234, 242)')
  })

  test('every label on the lifecycle and Metadata cards is one style', async ({ page }) => {
    await page.goto(jobUrl(JOBS.COMPLETED_1))
    await expect(page.locator('.timestamps')).toBeVisible()
    const styles = await page.locator('.timestamps .label, .meta .label').evaluateAll((els) =>
      els.map((e) => { const c = getComputedStyle(e); return `${c.color}|${c.fontSize}|${c.fontWeight}|${c.textTransform}` }))
    expect(styles.length).toBeGreaterThan(6)
    expect(new Set(styles).size).toBe(1)
  })

  test('empty cards and rows collapse: no Job Metadata card, no Tenant row, when there is nothing to show', async ({ page }) => {
    // FAILED_4 is seeded with no tenant and no metadata (COMPLETED_1 has both: it must show them).
    await page.goto(jobUrl(JOBS.FAILED_4))
    await expect(page.locator('.meta')).toBeVisible()
    await expect(page.locator('.meta-item', { hasText: 'Worker' })).toBeVisible()
    await expect(page.locator('.job-metadata')).toHaveCount(0)
    await expect(page.locator('.meta-item', { hasText: 'Tenant' })).toHaveCount(0)
    // ... and the same card does show them when the job has them.
    await page.goto(jobUrl(JOBS.COMPLETED_1))
    await expect(page.locator('.job-metadata')).toBeVisible()
    await expect(page.locator('.meta-item', { hasText: 'Tenant' }).locator('.value')).toHaveText('acme')
  })
})

test.describe('D4: one error card', () => {
  test('the dead-letter verdict is a strip inside the error card, with the attempt line', async ({ page }) => {
    await page.goto(jobUrl(JOBS.DEADLETTERED_1))
    await expect(page.locator('.job-detail > .error-box')).toHaveCount(1)
    await expect(page.locator('.job-detail > .dead-letter-box')).toHaveCount(0)
    const card = page.locator('.error-box')
    await expect(card.locator('.dead-letter-box')).toHaveCount(1)
    await expect(card.locator('.attempt')).toHaveText('Attempt 3/3')
    await expect(card.locator('.attempt')).not.toContainText('failed')
    await expect(card.locator('.dead-letter-box')).toContainText(/Dead-lettered .* ago after 3\/3 attempts/)
    await expect(card.locator('.dead-letter-box pre')).toHaveText('max retries exhausted')
    // The error text is on the page once: the strip keeps only what the cause line does not say.
    expect(((await card.innerText()).match(/rate limit exceeded/g) ?? []).length).toBe(1)
  })

  test('there is no second dashed red box', async ({ page }) => {
    await page.goto(jobUrl(JOBS.DEADLETTERED_1))
    // Prove both boxes rendered before measuring them (an empty list would pass anything).
    await expect(page.locator('.error-box .dead-letter-box')).toBeVisible()
    const styles = await page.locator('.error-box, .error-box .dead-letter-box').evaluateAll((els) => els.map((e) => getComputedStyle(e).borderTopStyle))
    expect(styles).toHaveLength(2)
    expect(styles).not.toContain('dashed')
  })
})

test.describe('D5: freezing moves nothing and overlaps nothing', () => {
  test('1280: the title and the cards do not move when the page is frozen, and the notice names the job', async ({ page }) => {
    await page.goto(jobUrl(JOBS.RUNNING_1))
    await expect(page.getByTestId('live-toggle')).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    const h1 = await y(page, 'h1')
    const card = await y(page, '.timestamps')
    await page.getByTestId('live-toggle').click()
    const notice = page.getByTestId('frozen-notice')
    await expect(notice).toBeVisible()
    await expect(notice).toContainText(/Frozen at \d\d:\d\d:\d\d/)
    await expect(notice).toContainText('This job is not refreshing')
    expect(await y(page, 'h1')).toBe(h1)
    expect(await y(page, '.timestamps')).toBe(card)
    // Not cramped: a 44px Resume, 12px text, room around it.
    const resume = (await notice.getByRole('button', { name: 'Resume' }).boundingBox())!
    expect(resume.height).toBeGreaterThanOrEqual(44)
    expect(await notice.evaluate((el) => parseFloat(getComputedStyle(el).fontSize))).toBeGreaterThanOrEqual(12)
    expect(await notice.evaluate((el) => parseFloat(getComputedStyle(el).columnGap))).toBeGreaterThanOrEqual(12)
  })

  test('1280: the paused control does not run under the status pills', async ({ page }) => {
    await page.goto(jobUrl(JOBS.RUNNING_1))
    await expect(page.getByTestId('live-toggle')).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    await page.getByTestId('live-toggle').click()
    await expect(page.getByTestId('live-toggle')).toHaveAttribute('data-mode', 'paused')
    const chips = await page.locator('[data-chip]').evaluateAll((els) => els.map((e) => e.getBoundingClientRect().right))
    expect(chips.length).toBeGreaterThan(0)
    const toggle = (await page.getByTestId('live-toggle').boundingBox())!
    expect(Math.max(...chips)).toBeLessThanOrEqual(toggle.x)
    const left = await page.locator('.ticker-left').evaluate((el) => el.getBoundingClientRect().right)
    const strip = await page.locator('.shell-status').evaluate((el) => el.getBoundingClientRect().left)
    expect(left).toBeLessThanOrEqual(strip)
  })

  test('375: freezing does not move the title either', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 812 })
    await page.goto(jobUrl(JOBS.RUNNING_1))
    await expect(page.getByTestId('live-toggle')).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    const h1 = await y(page, 'h1')
    await page.getByTestId('live-toggle').click()
    await expect(page.getByTestId('frozen-notice')).toBeVisible()
    expect(await y(page, 'h1')).toBe(h1)
  })

  test('the same on a list page (the notice is shared): nothing moves', async ({ page }) => {
    await page.goto('/#/queues')
    await expect(page.getByTestId('live-toggle')).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    const h1 = await y(page, 'h1')
    await page.getByTestId('live-toggle').click()
    await expect(page.getByTestId('frozen-notice')).toContainText('Lists are not refreshing')
    expect(await y(page, 'h1')).toBe(h1)
  })
})

test.describe('D6: missing is not failed', () => {
  test('a missing id is a quiet state; a failed load is an alert with a different icon, heading and Retry', async ({ page }) => {
    await page.goto('/#/jobs/00000000-0000-4000-8000-000000000000')
    const missing = page.locator('.page-state[data-kind="missing"]')
    await expect(missing).toBeVisible()
    await expect(page.getByRole('alert')).toHaveCount(0)
    await expect(page.locator('.error-banner')).toHaveCount(0)
    await expect(page.getByRole('heading', { level: 1 })).toHaveText('Job not found')
    // The sentence is said once on the page.
    await expect(page.getByText(/not found/i)).toHaveCount(1)
    const missingIcon = await missing.locator('svg path').getAttribute('d')

    const failedPage = await page.context().newPage()
    await failedPage.route((u) => new URL(u).pathname === `${SERVICE}GetJob`, (r) => r.fulfill({ status: 500, contentType: 'application/json', body: JSON.stringify({ code: 'internal', message: 'boom' }) }))
    await failedPage.goto(jobUrl(JOBS.COMPLETED_2))
    const failed = failedPage.locator('.page-state[data-kind="failed"]')
    await expect(failed).toBeVisible()
    await expect(failedPage.getByRole('alert')).toHaveCount(1)
    await expect(failedPage.getByRole('heading', { level: 1 })).toHaveText("Couldn't load this job")
    // One sentence, not the heading again: the cause only.
    await expect(failed.locator('.line')).toHaveText('The server hit an error.')
    await expect(failed).not.toContainText(/while loading/i)
    await expect(failedPage.getByRole('button', { name: 'Reload', exact: true })).toBeVisible()
    await expect(failedPage.getByRole('button', { name: 'Retry' })).toHaveCount(0)
    expect(await failed.locator('svg path').getAttribute('d')).not.toBe(missingIcon)
  })
})

test.describe('D7 and D8: the primary action, and confirms that say what they do', () => {
  test('Retry is the one primary button on a failed job; Delete stays the quiet red one', async ({ page }) => {
    await page.goto(jobUrl(JOBS.FAILED_4))
    await expect(page.locator('.actions .btn-retry')).toHaveClass(/primary/)
    await expect(page.locator('.actions .btn-delete')).toHaveClass(/destructive/)
    await expect(page.locator('.actions .primary')).toHaveCount(1)
  })

  test('B1: the caption is right next to Retry, wired to it, and names the real risk', async ({ page }) => {
    // This job has a saved checkpoint, so a restart really does clear something.
    await rewriteRpc(page, 'GetJob', (m) => {
      m.checkpoints = [{ id: 'cp-1', jobId: JOBS.FAILED_4, callIndex: 0, callType: 'Charge', result: b64('{"ok":true}'), createdAt: new Date().toISOString() }]
    }, isJob(JOBS.FAILED_4))
    await page.goto(jobUrl(JOBS.FAILED_4))
    const retry = page.locator('.actions .btn-retry')
    const note = page.locator('.actions .note')
    await expect(note).toHaveText('Restarts from the beginning. Saved checkpoints are cleared, so steps with side effects (charges, emails) run again.')
    await expect(retry).toHaveAttribute('aria-describedby', 'restart-note')
    await expect(note).toHaveAttribute('id', 'restart-note')
    const b = (await retry.boundingBox())!
    const n = (await note.boundingBox())!
    // I6 A10: UNDER the Retry/Delete pair (never between the buttons), right beside Retry's row: within one line of it
    // vertically, and overlapping the pair's horizontal span.
    const d = (await page.locator('.actions .btn-delete').boundingBox())!
    expect(n.y).toBeGreaterThanOrEqual(Math.max(b.y + b.height, d.y + d.height) - 1)
    expect(n.y - (b.y + b.height)).toBeLessThan(16)
    expect(n.x).toBeLessThan(d.x + d.width)
    expect(n.x + n.width).toBeGreaterThan(b.x)
  })

  test('B1: a job with nothing to clear says only what is true: "Restarts the job."', async ({ page }) => {
    await rewriteRpc(page, 'GetJob', (m) => { m.checkpoints = [] }, isJob(JOBS.FAILED_4))
    await page.goto(jobUrl(JOBS.FAILED_4))
    await expect(page.locator('.actions .note')).toHaveText('Restarts the job.')
    await expect(page.locator('.actions .note')).not.toContainText('checkpoints')
  })

  test('B1: Requeue carries the same caption, and the Requeue confirm uses the same risk sentence', async ({ page }) => {
    await page.goto(jobUrl(JOBS.DEADLETTERED_1))
    await expect(page.locator('.actions .btn-requeue')).toHaveAttribute('aria-describedby', 'restart-note')
    await page.locator('.actions .btn-requeue').click()
    await expect(page.getByRole('dialog')).toContainText('Saved checkpoints are cleared, so steps with side effects (charges, emails) run again.')
  })

  test('Requeue is primary on a dead-lettered job, and Pause is secondary on a running one', async ({ page }) => {
    await page.goto(jobUrl(JOBS.DEADLETTERED_1))
    await expect(page.locator('.actions .btn-requeue')).toHaveClass(/primary/)
    await page.goto(jobUrl(JOBS.RUNNING_1))
    await expect(page.locator('.actions .btn-pause')).toHaveClass(/secondary/)
    await expect(page.locator('.actions .primary')).toHaveCount(0)
  })

  test('the requeue confirm is short, neutral, and has no red scope box or CLI mention', async ({ page }) => {
    await page.goto(jobUrl(JOBS.DEADLETTERED_1))
    await page.locator('.actions .btn-requeue').click()
    const dialog = page.getByRole('dialog')
    await expect(dialog).toContainText('replays the job FROM SCRATCH')
    await expect(dialog).not.toContainText('sdj')
    await expect(dialog.locator('.blast-radius')).toHaveCount(0)
    await dialog.getByRole('textbox').fill('REQUEUE')
    await expect(dialog.getByRole('button', { name: 'Requeue' })).toHaveClass(/primary/)
    await expect(dialog.getByRole('button', { name: 'Requeue' })).not.toHaveClass(/solid/)
  })

  test('deleting a running job recommends cancelling first, and the button gets there without sending anything', async ({ page }) => {
    const del = countRpc(page, 'DeleteJob')
    const cancel = countRpc(page, 'CancelJob')
    await page.goto(jobUrl(JOBS.RUNNING_1))
    await page.locator('.actions .btn-delete').click()
    const dialog = page.getByRole('dialog')
    await expect(dialog).toContainText('Recommended: cancel the job first')
    await dialog.getByRole('button', { name: 'Cancel the job first' }).click()
    await expect(page.getByRole('dialog')).toContainText('Cancel running job')
    await expect(page.getByRole('dialog')).toContainText('cooperatively')
    await page.getByRole('dialog').getByRole('button', { name: 'Cancel', exact: true }).click()
    await expect(page.getByRole('dialog')).toHaveCount(0)
    expect(del.count).toBe(0)
    expect(cancel.count).toBe(0)
  })

  test('deleting a finished job offers no cancel-first', async ({ page }) => {
    await page.goto(jobUrl(JOBS.COMPLETED_2))
    await page.locator('.actions .btn-delete').click()
    await expect(page.getByRole('dialog')).toContainText('Delete this job permanently?')
    await expect(page.getByRole('dialog').getByRole('button', { name: 'Cancel the job first' })).toHaveCount(0)
  })
})

test.describe('D9: 375 triage order', () => {
  test.use({ viewport: { width: 375, height: 812 } })

  test('actions, then the error, then Related, then the arguments, and only then the reference facts', async ({ page }) => {
    await page.goto(jobUrl(JOBS.DEADLETTERED_1))
    await expect(page.locator('.error-box')).toBeVisible()
    // I6 item 7: the one order is error, then the same-type pivot, then the lifecycle (it used to lead on a desktop only).
    const order = ['.actions .btn-requeue', '.error-box', '[data-testid="similar"]', '.timestamps', '.args-box', '.meta']
    const ys: number[] = []
    for (const sel of order) ys.push(await y(page, sel))
    expect(ys).toEqual([...ys].sort((a, b) => a - b))
    expect(new Set(ys).size).toBe(ys.length)
  })

  test('the job header keeps title and actions within 120px', async ({ page }) => {
    await page.goto(jobUrl(JOBS.FAILED_4))
    const h1 = (await page.locator('h1').boundingBox())!
    const actions = (await page.locator('.actions .btn-delete').boundingBox())!
    expect(actions.y + actions.height - h1.y).toBeLessThanOrEqual(120)
  })

  test('the workflow header keeps title and actions within 120px', async ({ page }) => {
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    await expect(items(page)).toHaveCount(5)
    const h1 = (await page.locator('h1').boundingBox())!
    const del = (await page.getByRole('button', { name: 'Delete workflow' }).boundingBox())!
    const open = (await page.getByRole('link', { name: 'Open root job' }).boundingBox())!
    expect(Math.max(del.y + del.height, open.y + open.height) - h1.y).toBeLessThanOrEqual(120)
    expect(del.height).toBeGreaterThanOrEqual(44)
    expect(open.height).toBeGreaterThanOrEqual(44)
  })

  test('a running job at 375 does not push the page sideways (the right-aligned "Running for" cell)', async ({ page }) => {
    await page.goto(jobUrl(JOBS.RUNNING_1))
    await expect(page.locator('.timestamps .end .value')).toContainText(/Running/i)
    const overflow = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)
    expect(overflow).toBeLessThanOrEqual(0)
    const cell = (await page.locator('.timestamps .end .value').boundingBox())!
    const card = (await page.locator('.timestamps').boundingBox())!
    expect(cell.x + cell.width).toBeLessThanOrEqual(card.x + card.width)
  })

  test('the status pills keep their words at 375', async ({ page }) => {
    await page.goto(jobUrl(JOBS.FAILED_4))
    // Collapsed: exactly ONE chip-like control (the summary), whose words name the first problem and count the rest,
    // and no chip anywhere else on the bar.
    const summary = page.getByTestId('shell-summary')
    await expect(summary).toHaveCount(1)
    await expect(summary).toHaveText(/^\s*\d+ failed\s*\+\d+\s*$/)
    await expect(summary).toHaveAttribute('aria-expanded', 'false')
    await expect(page.getByTestId('shell-details')).toHaveCount(0)
    await expect(page.locator('[data-chip]')).toHaveCount(0)
    // Expanded: the details hold every chip, each with its words; the rate is the exact phone form "N% lifetime".
    await summary.click()
    await expect(summary).toHaveAttribute('aria-expanded', 'true')
    await expect(page.getByTestId('shell-details')).toBeVisible()
    await expect(page.locator('[data-chip="failed"]')).toHaveText(/^\s*\d+ failed\s*$/)
    await expect(page.locator('[data-chip="failure-rate"]')).toHaveText(/^\s*\d+\.\d+% lifetime\s*$/)
  })

  test('the bottom nav is fixed: it overlaps the viewport bottom only, never the content flow', async ({ page }) => {
    await page.goto(jobUrl(JOBS.FAILED_4))
    await page.evaluate(() => window.scrollTo(0, 400))
    const nav = (await page.locator('.nav-rail').boundingBox())!
    expect(nav.y + nav.height).toBeLessThanOrEqual(812 + 1)
    expect(nav.y).toBeGreaterThan(812 - 120)
    expect(await page.locator('.nav-rail').evaluate((el) => getComputedStyle(el).position)).toBe('fixed')
  })
})

test.describe('D10: the detail panel and the selected row', () => {
  test('there is no minimap', async ({ page }) => {
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    await expect(items(page)).toHaveCount(5)
    await expect(page.locator('.minimap')).toHaveCount(0)
  })

  test('label and value sit side by side; parent and root are short ids with a copy; the button is sentence case', async ({ page }) => {
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    await items(page).nth(2).focus()
    await page.keyboard.press(' ')
    const panel = page.getByRole('complementary', { name: /Details for ProcessItem/ })
    await expect(panel).toBeVisible()
    const field = panel.locator('.detail-field').first()
    const label = (await field.locator('.detail-label').boundingBox())!
    const value = (await field.locator('.detail-value').boundingBox())!
    expect(value.x - label.x).toBeLessThanOrEqual(160)
    const parent = panel.locator('.detail-field', { hasText: 'Parent job' })
    await expect(parent.locator('.detail-value')).toHaveText(JOBS.WORKFLOW_ROOT.slice(0, 8))
    await expect(parent.getByRole('button', { name: 'Copy parent job id' })).toBeVisible()
    await expect(panel.getByRole('button', { name: 'View full detail', exact: true })).toBeVisible()
  })

  test('the selected row is a fill and an edge, not a hairline', async ({ page }) => {
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    await items(page).nth(2).focus()
    const before = await items(page).nth(2).evaluate((el) => getComputedStyle(el).backgroundColor)
    await page.keyboard.press(' ')
    await expect(items(page).nth(2)).toHaveAttribute('aria-selected', 'true')
    const row = items(page).nth(2)
    expect(await row.evaluate((el) => getComputedStyle(el).backgroundColor)).not.toBe(before)
    expect(await row.locator('.label-gutter').evaluate((el) => getComputedStyle(el).boxShadow)).not.toBe('none')
  })

  test('the page\'s own job is tagged "this job" in words, not only by an edge', async ({ page }) => {
    await page.goto(jobUrl(JOBS.WORKFLOW_CHILD_2))
    const row = page.locator('[role=treeitem][aria-current="true"]')
    await expect(row).toHaveCount(1)
    await expect(row.locator('.here')).toHaveText('this job')
  })

  test('the 375 close button is a 44px target', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 812 })
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    await items(page).nth(2).click({ position: { x: 20, y: 8 } })
    expect((await page.getByRole('button', { name: 'Close details' }).boundingBox())!.height).toBeGreaterThanOrEqual(44)
  })
})

test.describe('D11: only the cause is red', () => {
  test('the first line is red and the trace under it is not', async ({ page }) => {
    await page.addInitScript(() => localStorage.setItem('blackbox-theme', 'dark'))
    const err = 'panic: connection reset by peer\n  at gateway.(*Client).Charge (client.go:214)\n  at billing.Run (worker.go:88)'
    await rewriteRpc(page, 'GetJob', (m) => { m.job.lastError = err }, isJob(JOBS.FAILED_2))
    await page.goto(jobUrl(JOBS.FAILED_2))
    const cause = page.locator('.error-box .cause')
    await expect(cause).toHaveText('panic: connection reset by peer')
    await expect(cause).toHaveCSS('color', 'rgb(255, 92, 92)')
    await expect(page.locator('.error-box pre')).toHaveCSS('color', 'rgb(230, 234, 242)')
    await expect(page.locator('.error-box pre')).toContainText('at gateway.(*Client).Charge')
  })
})

test.describe('D12: the lifecycle', () => {
  test('wait and run are side by side, in order, with a plain-words alternative', async ({ page }) => {
    await page.goto(jobUrl(JOBS.FAILED_4))
    const rows = page.locator('.timestamps .duration-row')
    await expect(rows).toHaveCount(2)
    const wait = (await rows.nth(0).boundingBox())!
    const run = (await rows.nth(1).boundingBox())!
    expect(run.y).toBe(wait.y)
    expect(run.x).toBeGreaterThan(wait.x)
    await expect(page.locator('.timestamps p.visually-hidden')).toHaveText(/^Waited .+, ran .+, then failed\.$/)
    await expect(page.locator('.timestamps')).toContainText('Created')
    await expect(page.locator('.timestamps')).toContainText('Started')
  })

  test('a pending job has only an open wait and says it has not started', async ({ page }) => {
    await page.goto(jobUrl(JOBS.PENDING_1))
    await expect(page.locator('.timestamps .duration-row')).toHaveCount(1)
    await expect(page.locator('.timestamps')).toContainText('not yet')
    await expect(page.locator('.timestamps p.visually-hidden')).toHaveText(/^Waiting .+ so far\.$/)
  })
})

test.describe('D13: what else is affected', () => {
  test('the similar-failures link carries the real count for the type', async ({ page }) => {
    const res = await page.request.post(`${SERVICE}ListJobs`, { data: { status: 'failed', type: 'SendEmail', page: 1, limit: 1 } })
    const total = Number((await res.json()).total)
    expect(total).toBeGreaterThan(0)
    await page.goto(jobUrl(JOBS.FAILED_4))
    // I6 item 7: the pivot sits directly under the Last Error card, no longer inside Related.
    const link = page.getByTestId('similar').getByRole('link', { name: /^Failed SendEmail jobs/ })
    await expect(link).toHaveText(`Failed SendEmail jobs (${total})`)
    await expect(link).toHaveAttribute('href', '#/jobs?status=attention&type=SendEmail')
  })

  test('a child job shows its sibling failures in the same card the workflow page has', async ({ page }) => {
    await rewriteRpc(page, 'GetWorkflow', (m) => { m.children[2].status = 'failed'; m.children[2].lastError = 'boom: sibling failed' })
    await page.goto(jobUrl(JOBS.WORKFLOW_CHILD_1))
    const card = page.getByRole('region', { name: /Also failed in this workflow \(1\)/ })
    await expect(card).toBeVisible()
    await expect(card.getByRole('link')).toHaveAttribute('href', `#/jobs/${JOBS.WORKFLOW_CHILD_3}`)
    await expect(card).toContainText('boom: sibling failed')
    // The timeline's toggle is the one control; the card has none of its own.
    await expect(card.getByRole('button')).toHaveCount(0)
    await page.getByRole('button', { name: /Show failed only/ }).click()
    await expect(page.getByRole('button', { name: /Showing failed only/ })).toHaveAttribute('aria-pressed', 'true')
  })

  test('a job that is itself the only failure lists no siblings', async ({ page }) => {
    await rewriteRpc(page, 'GetWorkflow', (m) => { m.children[2].status = 'failed' })
    await page.goto(jobUrl(JOBS.WORKFLOW_CHILD_3))
    await expect(items(page)).toHaveCount(5)
    await expect(page.locator('[role=treeitem].row-failed')).toHaveCount(1)
    await expect(page.getByRole('region', { name: /Also failed in this workflow/ })).toHaveCount(0)
  })
})

test.describe('dialogs take the keyboard the instant they open', () => {
  test('Escape pressed in the same tick as the dialog opening still closes it (focus is already inside)', async ({ page }) => {
    await page.goto(jobUrl(JOBS.COMPLETED_2))
    await expect(page.locator('.actions .btn-delete')).toBeVisible()
    // No timers run between the click and the keypress: only microtasks (Svelte's render flush).
    const state = await page.evaluate(async () => {
      ;(document.querySelector('.actions .btn-delete') as HTMLElement).click()
      for (let i = 0; i < 20 && !document.querySelector('[role=dialog]'); i++) await Promise.resolve()
      const dialog = document.querySelector('[role=dialog]') as HTMLElement | null
      const focusInside = !!dialog && dialog.parentElement!.contains(document.activeElement)
      document.activeElement?.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true, cancelable: true }))
      await new Promise((r) => setTimeout(r, 50))
      return { opened: !!dialog, focusInside, stillOpen: !!document.querySelector('[role=dialog]') }
    })
    expect(state).toEqual({ opened: true, focusInside: true, stillOpen: false })
    await expect(page).toHaveURL(new RegExp(`#/jobs/${JOBS.COMPLETED_2}$`))
  })
})

const iso = (msAgo: number) => new Date(Date.now() - msAgo).toISOString()

test.describe('B2: the lifecycle bar is in proportion and says when it is not', () => {
  const retime = (waitMs: number, runMs: number) => (m: Record<string, any>) => {
    m.job.status = 'completed'
    m.job.createdAt = iso(waitMs + runMs + 1000)
    m.job.startedAt = iso(runMs + 1000)
    m.job.completedAt = iso(1000)
  }
  const width = (page: Page, sel: string) => page.locator(`.timestamps ${sel}`).evaluate((el) => el.getBoundingClientRect().width)

  test('5s:30s is a fair split, with no break', async ({ page }) => {
    await rewriteRpc(page, 'GetJob', retime(5000, 30_000), isJob(JOBS.COMPLETED_2))
    await page.goto(jobUrl(JOBS.COMPLETED_2))
    await expect(page.locator('.timestamps .fill')).toHaveCount(2)
    await expect(page.locator('.timestamps .fill.tiny')).toHaveCount(0)
    const ratio = (await width(page, '.fill.wait')) / (await width(page, '.fill.run'))
    expect(ratio).toBeGreaterThan(0.12)
    expect(ratio).toBeLessThan(0.22)
  })

  test('2s:1h59m does NOT look like 5s:30s: the wait is a minimum-width segment wearing a break and a title', async ({ page }) => {
    await rewriteRpc(page, 'GetJob', retime(2000, 7_140_000), isJob(JOBS.COMPLETED_2))
    await page.goto(jobUrl(JOBS.COMPLETED_2))
    const tiny = page.locator('.timestamps .fill.wait.tiny')
    await expect(tiny).toHaveCount(1)
    await expect(tiny.locator('svg.break-mark')).toHaveCount(1)
    await expect(tiny).toHaveAttribute('title', /Not to scale: the wait \(2s\)/)
    expect(await width(page, '.fill.wait')).toBeGreaterThanOrEqual(6)
    expect(await width(page, '.fill.run')).toBeGreaterThan(20 * (await width(page, '.fill.wait')))
    // The figures stay the truth.
    await expect(page.locator('.timestamps .duration-row').nth(0)).toContainText('2s')
    await expect(page.locator('.timestamps .duration-row').nth(1)).toContainText('1h59m')
  })

  test('a finished job whose end was not recorded shows its run time as unknown and does not count up', async ({ page }) => {
    await rewriteRpc(page, 'GetJob', (m) => { m.job.status = 'completed'; delete m.job.completedAt }, isJob(JOBS.COMPLETED_2))
    await page.goto(jobUrl(JOBS.COMPLETED_2))
    await expect(page.locator('.timestamps .stage.end .value')).toHaveText('not recorded')
    await expect(page.locator('.timestamps .duration-row').nth(1).locator('.value')).toHaveText('—')
    await expect(page.locator('.timestamps p.visually-hidden')).toContainText('ran for an unknown time')
  })
})

test.describe('B3: "Running for 5m38s" has its space, in every state', () => {
  const spaced = async (page: Page) => {
    const text = await page.locator('.timestamps .stage.end .value').innerText()
    expect(text).toMatch(/^Running\s+for\s+\d/)
    expect(await page.locator('.timestamps').innerText()).not.toMatch(/Runningfor/i)
  }

  test('a running job', async ({ page }) => {
    await page.goto(jobUrl(JOBS.RUNNING_1))
    await expect(page.locator('.timestamps .stage.end .value')).toContainText('for')
    await spaced(page)
  })

  test('a running workflow child', async ({ page }) => {
    await page.goto(jobUrl(JOBS.WORKFLOW_CHILD_2))
    await expect(page.locator('.timestamps .stage.end .value')).toContainText('for')
    await spaced(page)
  })

  test('while frozen, and while stale', async ({ page }) => {
    await noLiveStream(page)
    let calls = 0
    await page.route((u) => new URL(u).pathname === `${SERVICE}GetJob`, (route) => (++calls === 1 ? route.continue() : route.fulfill({ status: 503, contentType: 'application/json', body: JSON.stringify({ code: 'unavailable', message: 'x' }) })))
    await page.goto(jobUrl(JOBS.RUNNING_1))
    await expect(page.locator('.timestamps .stage.end .value')).toContainText('for')
    await page.getByTestId('live-toggle').click()
    await expect(page.getByTestId('frozen-notice')).toBeVisible()
    await spaced(page)
    await page.getByTestId('frozen-notice').getByRole('button', { name: 'Resume' }).click()
    await expect(page.getByTestId('job-stale')).toBeVisible({ timeout: 9000 })
    await spaced(page)
  })
})

test.describe('one clock: the card agrees with itself', () => {
  test('a pending job: "Created 10m10s ago" and "Wait 10m10s" are the same figure', async ({ page }) => {
    await page.goto(jobUrl(JOBS.PENDING_1))
    await expect(page.locator('.timestamps .duration-row').first()).toBeVisible()
    for (let i = 0; i < 4; i++) {
      const { ago, wait } = await page.evaluate(() => ({
        ago: document.querySelector('.timestamps .stage .value')!.textContent!.replace(/\s*ago$/, '').trim(),
        wait: document.querySelector('.timestamps .duration-row .value')!.textContent!.trim(),
      }))
      expect(wait).toBe(ago)
      // Sampling across real time is the test (two figures must agree at every instant), so a pause between samples
      // is the thing under test, not a wait for state.
      await page.waitForTimeout(700)
    }
  })
})

test.describe('B4: a job with no start time is not placed in time', () => {
  test('1280: the marker is at the left of the track with its label, whatever its created time', async ({ page }) => {
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    await expect(items(page)).toHaveCount(5)
    const row = page.locator('[role=treeitem]', { has: page.locator('.marker-diamond') })
    await expect(row).toHaveCount(1)
    const track = (await row.locator('.timeline').boundingBox())!
    const marker = (await row.locator('.marker').boundingBox())!
    expect(marker.x - track.x).toBeLessThan(40)
    await expect(row.locator('.no-start')).toHaveText('no start time')
  })

  test('375: the pending row says "no start time" and its marker is at the left of the track', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 812 })
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    await expect(items(page)).toHaveCount(5)
    const row = page.locator('[role=treeitem]', { has: page.locator('.mark.pending') })
    await expect(row).toHaveCount(1)
    await expect(row.locator('.dur')).toHaveText('no start time')
    const track = (await row.locator('.track').boundingBox())!
    const mark = (await row.locator('.mark').boundingBox())!
    expect(mark.x - track.x).toBeLessThan(24)
  })
})

test.describe('375: the chart does not bury its first bar', () => {
  test.use({ viewport: { width: 375, height: 812 } })

  test('the chrome above the first row is one compact block; the legend is a popover', async ({ page }) => {
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    await expect(items(page)).toHaveCount(5)
    const chart = (await page.locator('.waterfall-chart').boundingBox())!
    const first = (await items(page).first().boundingBox())!
    expect(first.y - chart.y).toBeLessThanOrEqual(150)
    await expect(page.getByRole('list', { name: 'Status legend' })).toBeHidden()
    await page.locator('.key summary').click()
    await expect(page.getByRole('list', { name: 'Status legend' })).toBeVisible()
    expect((await page.locator('.key summary').boundingBox())!.height).toBeGreaterThanOrEqual(44)
  })

  test('every bar stays inside its track (nothing overflows the row)', async ({ page }) => {
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    await expect(items(page)).toHaveCount(5)
    const over = await page.locator('[role=tree] .track').evaluateAll((tracks) =>
      tracks.map((t) => {
        const box = t.getBoundingClientRect()
        return [...t.querySelectorAll('.fill, .mark')].filter((f) => { const b = f.getBoundingClientRect(); return b.right > box.right + 1 || b.left < box.left - 1 }).length
      }))
    expect(over.length).toBeGreaterThan(0)
    expect(over.reduce((a, b) => a + b, 0)).toBe(0)
  })

  test('the break mark here is the same slanted mark as in the key', async ({ page }) => {
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    await expect(items(page)).toHaveCount(5)
    const inList = await page.locator('[role=tree] .break svg path').first().getAttribute('d')
    await page.locator('.key summary').click()
    expect(await page.getByTestId('legend-break').locator('svg path').first().getAttribute('d')).toBe(inList)
  })
})

test.describe('the timeline keeps up with time and with the data', () => {
  test('a running bar advances without any new data', async ({ page }) => {
    await noLiveStream(page)
    await rewriteRpc(page, 'GetWorkflow', (m) => {
      m.children = []
      m.fanOuts = []
      m.root.status = 'running'
      m.root.createdAt = iso(8000)
      m.root.startedAt = iso(5000)
      delete m.root.completedAt
    })
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    const label = page.locator('[role=tree] .bar-label').first()
    await expect(label).toBeVisible()
    const first = await label.textContent()
    // Waits on state: the label must CHANGE with no new data (the chart's own clock), so poll for the change.
    await expect(label).not.toHaveText(first!, { timeout: 5000 })
  })

  test('Enter and Space on a link or button inside a row keep their own meaning', async ({ page }) => {
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    await expect(items(page)).toHaveCount(5)
    // The tree must not swallow the key: by the time it reaches window, nobody called preventDefault on it.
    await page.evaluate(() => {
      ;(window as any).__enter = []
      window.addEventListener('keydown', (e) => { if (e.key === 'Enter') (window as any).__enter.push(e.defaultPrevented) })
    })
    await items(page).nth(2).locator('a.job-link').focus()
    await page.keyboard.press('Enter')
    await expect(page).toHaveURL(new RegExp(`#/jobs/${JOBS.WORKFLOW_CHILD_1}$`))
    expect(await page.evaluate(() => (window as any).__enter)).toEqual([false])
  })

  test('a selected job stays open when the failed-only filter hides its row', async ({ page }) => {
    await rewriteRpc(page, 'GetWorkflow', (m) => { m.children[2].status = 'failed' })
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    await items(page).nth(2).focus()
    await page.keyboard.press(' ')
    const panel = page.getByRole('complementary', { name: /Details for ProcessItem/ })
    await expect(panel).toBeVisible()
    await page.getByRole('button', { name: /Show failed only/ }).click()
    await expect(items(page)).toHaveCount(3)
    await expect(panel).toBeVisible()
    await expect(page.getByText('no longer in this workflow')).toHaveCount(0)
  })

  test('a selected job that leaves the workflow says so instead of vanishing', async ({ page }) => {
    await noLiveStream(page)
    let calls = 0
    await page.route((u) => new URL(u).pathname === `${SERVICE}GetWorkflow`, async (route) => {
      const response = await route.fetch()
      const body = await response.json()
      if (++calls > 1) body.children = body.children.filter((c: any) => c.id !== JOBS.WORKFLOW_CHILD_1)
      const headers = { ...response.headers(), 'content-type': 'application/json' }
      delete headers['content-length']
      await route.fulfill({ status: 200, headers, body: JSON.stringify(body) })
    })
    await page.goto(wfUrl(JOBS.WORKFLOW_ROOT))
    await items(page).nth(2).focus()
    await page.keyboard.press(' ')
    await expect(page.getByRole('complementary', { name: /Details for ProcessItem/ })).toBeVisible()
    await expect(page.getByText('That job is no longer in this workflow.')).toBeVisible({ timeout: 9000 })
    await expect(page.getByRole('complementary', { name: /Details for/ })).toHaveCount(0)
    await page.getByRole('button', { name: 'Close', exact: true }).click()
    await expect(page.getByText('no longer in this workflow')).toHaveCount(0)
  })
})

const withCheckpoints = (page: Page, n = 2) =>
  rewriteRpc(page, 'GetJob', (m) => {
    m.checkpoints = Array.from({ length: n }, (_, i) => ({ id: `cp-${i}`, jobId: JOBS.FAILED_4, callIndex: i, callType: 'Charge', result: b64('{"ok":true}'), createdAt: new Date().toISOString() }))
  }, isJob(JOBS.FAILED_4))
const noCheckpoints = (page: Page) => rewriteRpc(page, 'GetJob', (m) => { m.checkpoints = [] }, isJob(JOBS.FAILED_4))

test.describe('the checkpoint caption is a warning, the short one is not', () => {
  const LONG = 'Restarts from the beginning. Saved checkpoints are cleared, so steps with side effects (charges, emails) run again.'

  test('with checkpoints: the long text is visible, full-strength, 13px, with a warning glyph, and Retry points at it by a unique id', async ({ page }) => {
    await page.addInitScript(() => localStorage.setItem('blackbox-theme', 'dark'))
    await withCheckpoints(page)
    await page.goto(jobUrl(JOBS.FAILED_4))
    const retry = page.locator('.actions .btn-retry')
    const note = page.locator('.actions .note')
    await expect(note).toBeVisible()
    await expect(note).toContainText(LONG)
    await expect(note).toHaveClass(/risk/)
    await expect(note.locator('svg.glyph')).toHaveCount(1)
    await expect(note).toHaveCSS('font-size', '13px')
    await expect(note).toHaveCSS('color', 'rgb(230, 234, 242)')
    // Unique id, and Retry is described by exactly it.
    const id = await note.getAttribute('id')
    expect(id).toBeTruthy()
    expect(await page.locator(`[id="${id}"]`).count()).toBe(1)
    await expect(retry).toHaveAttribute('aria-describedby', id!)
    expect(await retry.evaluate((el, i) => document.getElementById(i)?.textContent?.replace(/\s+/g, ' ').trim(), id!)).toBe(LONG)
    // Desktop (I6): UNDER the pair of buttons, never between Retry and Delete, and close to Retry's row.
    const b = (await retry.boundingBox())!
    const d = (await page.locator('.actions .btn-delete').boundingBox())!
    const n = (await note.boundingBox())!
    expect(n.y).toBeGreaterThanOrEqual(Math.max(b.y + b.height, d.y + d.height) - 1)
    expect(n.y - (b.y + b.height)).toBeLessThan(16)
    // Retry and Delete are adjacent: nothing sits between them.
    expect(Math.abs(d.y - b.y)).toBeLessThanOrEqual(1)
    expect(Math.abs(d.x - (b.x + b.width))).toBeLessThanOrEqual(16)
    // The caption is under the pair: it overlaps the pair's horizontal span, it does not start to the right of it.
    expect(n.x).toBeLessThan(d.x + d.width)
    expect(n.x + n.width).toBeGreaterThan(b.x)
  })

  test('without checkpoints: the short text is quieter (secondary colour, 12px, no glyph)', async ({ page }) => {
    await page.addInitScript(() => localStorage.setItem('blackbox-theme', 'dark'))
    await noCheckpoints(page)
    await page.goto(jobUrl(JOBS.FAILED_4))
    const note = page.locator('.actions .note')
    await expect(note).toHaveText('Restarts the job.')
    await expect(note).not.toHaveClass(/risk/)
    await expect(note.locator('svg.glyph')).toHaveCount(0)
    await expect(note).toHaveCSS('font-size', '12px')
    await expect(note).toHaveCSS('color', 'rgb(154, 164, 184)')
  })
})

test.describe('375: the action row is one flush, top-aligned pair with the caption under it', () => {
  test.use({ viewport: { width: 375, height: 812 } })

  for (const [name, setup, text] of [
    ['with checkpoints', withCheckpoints, 'Restarts from the beginning.'],
    ['without checkpoints', noCheckpoints, 'Restarts the job.'],
  ] as const) {
    test(`${name}: Retry and Delete share a top, sit within 16px of each other, and the caption is full width beneath`, async ({ page }) => {
      await setup(page)
      await page.goto(jobUrl(JOBS.FAILED_4))
      const retry = (await page.locator('.actions .btn-retry').boundingBox())!
      const del = (await page.locator('.actions .btn-delete').boundingBox())!
      const note = page.locator('.actions .note')
      await expect(note).toContainText(text)
      const n = (await note.boundingBox())!
      expect(Math.abs(del.y - retry.y)).toBeLessThanOrEqual(1)
      const gap = del.x - (retry.x + retry.width)
      expect(gap).toBeGreaterThanOrEqual(0)
      expect(gap).toBeLessThanOrEqual(16)
      expect(n.y).toBeGreaterThanOrEqual(retry.y + retry.height - 1)
      expect(n.width).toBeGreaterThan(300)
      expect(n.x).toBeLessThanOrEqual(retry.x + 1)
    })
  }

  test('the same pair holds for Cancel and Delete on a running job (no caption)', async ({ page }) => {
    await page.goto(jobUrl(JOBS.RUNNING_1))
    const boxes = await Promise.all(['.btn-pause', '.btn-cancel', '.btn-delete'].map(async (c) => (await page.locator(`.actions ${c}`).boundingBox())!))
    for (const b of boxes) expect(Math.abs(b.y - boxes[0].y)).toBeLessThanOrEqual(1)
    for (let i = 1; i < boxes.length; i++) expect(boxes[i].x - (boxes[i - 1].x + boxes[i - 1].width)).toBeLessThanOrEqual(16)
  })
})

test.describe('"Retry" is the job action; reloading data is "Reload"', () => {
  test('the stale strip and the failed-load page say Reload, as visible text and as the accessible name', async ({ page }) => {
    await page.route((u) => new URL(u).pathname === `${SERVICE}GetJob`, (r) => r.fulfill({ status: 500, contentType: 'application/json', body: JSON.stringify({ code: 'internal', message: 'boom' }) }))
    await page.goto(jobUrl(JOBS.COMPLETED_2))
    const reload = page.locator('.page-state').getByRole('button', { name: 'Reload', exact: true })
    await expect(reload).toBeVisible()
    await expect(reload).toHaveText('Reload')
    await expect(page.getByRole('button', { name: /retry/i })).toHaveCount(0)
  })

  test('on a failed job the only Retry is the job action', async ({ page }) => {
    await page.goto(jobUrl(JOBS.FAILED_4))
    await expect(page.getByRole('button', { name: 'Retry', exact: true })).toHaveCount(1)
    await expect(page.locator('.actions .btn-retry')).toHaveText('Retry')
  })
})
