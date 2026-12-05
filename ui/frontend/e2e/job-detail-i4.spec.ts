import { test, expect, type Page } from '@playwright/test'
import { JOBS } from './helpers/seed-data'
import { b64, countRpc, failRpc, noLiveStream, rewriteRpc } from './helpers/rpc'

// I4: job detail and the workflow timeline. Read-only against the seeded data
// (every mutation here is stubbed or cancelled), so the order of specs does not matter.

const jobUrl = (id: string) => `/#/jobs/${id}`
const isJob = (id: string) => (request: Record<string, any>) => request.id === id

const tree = (page: Page) => page.getByRole('tree')
const treeItems = (page: Page) => page.getByRole('treeitem')

async function noHorizontalScroll(page: Page) {
  const overflow = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)
  expect(overflow).toBeLessThanOrEqual(0)
}

test.describe('Job detail: leaving it keeps the list you came from', () => {
  test('the Jobs crumb returns to the filtered list when the list is right behind (history)', async ({ page }) => {
    await page.goto('/#/jobs?status=failed')
    await page.locator('.jobs-table tbody tr.job-row a.job-link').first().click()
    await expect(page.locator('.job-detail .header')).toBeVisible()
    await page.getByRole('navigation', { name: 'Breadcrumb' }).getByRole('link', { name: 'Jobs' }).click()
    await expect(page).toHaveURL(/#\/jobs\?status=failed$/)
    await expect(page.getByLabel('Filter by status')).toHaveValue('failed')
  })

  test('going back through history adds no history entry: one more Back leaves the list too', async ({ page }) => {
    await page.goto('/#/')
    await page.goto('/#/jobs?status=failed')
    await page.locator('.jobs-table tbody tr.job-row a.job-link').first().click()
    await expect(page.locator('.job-detail .header')).toBeVisible()
    await page.getByRole('navigation', { name: 'Breadcrumb' }).getByRole('link', { name: 'Jobs' }).click()
    await expect(page).toHaveURL(/#\/jobs\?status=failed$/)
    // Had the crumb pushed a new entry, Back would land on the job page again.
    await page.goBack()
    await expect(page).toHaveURL(/#\/$/)
  })

  test('after a reload (nothing behind us) the crumb opens the list with the filters last seen', async ({ page }) => {
    await page.goto('/#/jobs?status=paused&queue=default')
    await page.locator('.jobs-table tbody tr.job-row a.job-link').first().click()
    await expect(page.locator('.job-detail .header')).toBeVisible()
    await page.reload()
    const crumb = page.getByRole('navigation', { name: 'Breadcrumb' }).getByRole('link', { name: 'Jobs' })
    await expect(crumb).toHaveAttribute('href', /#\/jobs\?status=paused&queue=default$/)
    await crumb.click()
    await expect(page).toHaveURL(/#\/jobs\?status=paused&queue=default$/)
  })

  test('Escape goes back to the filtered list', async ({ page }) => {
    await page.goto('/#/jobs?status=failed')
    await page.locator('.jobs-table tbody tr.job-row a.job-link').first().click()
    await expect(page.locator('.job-detail .header')).toBeVisible()
    await page.keyboard.press('Escape')
    await expect(page).toHaveURL(/#\/jobs\?status=failed$/)
  })

  test('Escape in a dialog closes the dialog and stays on the job', async ({ page }) => {
    await page.goto(jobUrl(JOBS.COMPLETED_2))
    await page.locator('.actions .btn-delete').click()
    await expect(page.getByRole('dialog')).toBeVisible()
    await page.keyboard.press('Escape')
    await expect(page.getByRole('dialog')).toHaveCount(0)
    await expect(page).toHaveURL(new RegExp(`#/jobs/${JOBS.COMPLETED_2}$`))
  })

  test('c copies the id, but not while typing in a dialog', async ({ page, context }) => {
    await context.grantPermissions(['clipboard-read', 'clipboard-write'])
    await page.goto(jobUrl(JOBS.COMPLETED_2))
    await expect(page.locator('.job-detail .header')).toBeVisible()
    await page.keyboard.press('c')
    await expect.poll(() => page.evaluate(() => navigator.clipboard.readText())).toBe(JOBS.COMPLETED_2)

    await page.evaluate(() => navigator.clipboard.writeText('untouched'))
    await page.locator('.actions .btn-delete').click()
    const box = page.getByRole('dialog').getByRole('textbox')
    await box.press('c')
    await expect(box).toHaveValue('c')
    expect(await page.evaluate(() => navigator.clipboard.readText())).toBe('untouched')
  })
})

test.describe('Job detail: one action bar, with the consequence in words', () => {
  test('a dead-lettered job has exactly one Requeue, in the page actions, not in the dead-letter box', async ({ page }) => {
    await page.goto(jobUrl(JOBS.DEADLETTERED_1))
    await expect(page.locator('.dead-letter-box')).toBeVisible()
    await expect(page.locator('.btn-requeue')).toHaveCount(1)
    await expect(page.locator('.actions .btn-requeue')).toBeVisible()
    await expect(page.locator('.dead-letter-box').getByRole('button', { name: /requeue/i })).toHaveCount(0)
  })

  test('Retry and Requeue say what they clear, in a tooltip', async ({ page }) => {
    await page.goto(jobUrl(JOBS.FAILED_4))
    await expect(page.locator('.actions .btn-retry').locator('xpath=..')).toHaveAttribute('title', /checkpoints are cleared/)
    await page.goto(jobUrl(JOBS.DEADLETTERED_1))
    await expect(page.locator('.actions .btn-requeue').locator('xpath=..')).toHaveAttribute('title', /checkpoints are deleted/)
  })

  test('Requeue asks for the typed word and states the replay-from-scratch consequence', async ({ page }) => {
    await page.goto(jobUrl(JOBS.DEADLETTERED_1))
    await page.locator('.actions .btn-requeue').click()
    const dialog = page.getByRole('dialog')
    await expect(dialog).toContainText('replays the job FROM SCRATCH')
    const go = dialog.getByRole('button', { name: 'Requeue' })
    await expect(go).toBeDisabled()
    await dialog.getByRole('textbox').fill('REQUEUE')
    await expect(go).toBeEnabled()
    await dialog.getByRole('button', { name: 'Cancel' }).click()
    await expect(page.getByRole('dialog')).toHaveCount(0)
  })

  test('deleting a running job warns that the worker may still be mid-run', async ({ page }) => {
    await page.goto(jobUrl(JOBS.RUNNING_1))
    await page.locator('.actions .btn-delete').click()
    const dialog = page.getByRole('dialog')
    await expect(dialog).toContainText('does not check status')
    await expect(dialog).toContainText('mid-run')
    await expect(dialog).toContainText('Permanently deletes job')
    await expect(dialog.getByRole('button', { name: 'Delete job' })).toBeDisabled()
  })

  test('deleting a finished job carries no mid-run warning', async ({ page }) => {
    await page.goto(jobUrl(JOBS.COMPLETED_2))
    await page.locator('.actions .btn-delete').click()
    await expect(page.getByRole('dialog')).not.toContainText('mid-run')
  })
})

test.describe('Job detail: where this job sits', () => {
  test('a job links to its queue and to failed jobs of its type', async ({ page }) => {
    await page.goto(jobUrl(JOBS.FAILED_4))
    const related = page.getByTestId('similar')
    await expect(page.locator('.meta-item', { hasText: 'Queue' }).getByRole('link', { name: 'default', exact: true })).toHaveAttribute('href', '#/jobs?all=1&queue=default')
    const similar = related.getByRole('link', { name: /^Failed .* jobs/ })
    await similar.click()
    await expect(page).toHaveURL(/#\/jobs\?status=attention&type=/)
    await expect(page.getByLabel('Filter by status')).toHaveValue('attention')
  })

  test('the queue in the summary is a link into the list for that queue', async ({ page }) => {
    await page.goto(jobUrl(JOBS.COMPLETED_1))
    await page.locator('.meta-item', { hasText: 'Queue' }).getByRole('link').click()
    await expect(page).toHaveURL(/#\/jobs\?all=1&queue=emails$/)
  })

  test('a workflow child links to its parent, its root and the workflow, and its crumb names the workflow', async ({ page }) => {
    await page.goto(jobUrl(JOBS.WORKFLOW_CHILD_1))
    const related = page.locator('.relations')
    await expect(related.getByRole('link', { name: JOBS.WORKFLOW_ROOT.slice(0, 8) }).first()).toHaveAttribute('href', `#/jobs/${JOBS.WORKFLOW_ROOT}`)
    await expect(related.getByRole('link', { name: 'Open workflow' })).toHaveAttribute('href', `#/workflows/${JOBS.WORKFLOW_ROOT}`)
    const crumbs = page.getByRole('navigation', { name: 'Breadcrumb' })
    await expect(crumbs.getByRole('link', { name: /^Workflow / })).toHaveAttribute('href', `#/workflows/${JOBS.WORKFLOW_ROOT}`)
  })

  test('a standalone job shows no workflow section and no empty "none" row', async ({ page }) => {
    await page.goto(jobUrl(JOBS.COMPLETED_1))
    await expect(page.locator('.job-detail .header')).toBeVisible()
    await expect(page.locator('.workflow-section')).toHaveCount(0)
    // (no relations at all: the card is not drawn, so there is no empty "none" row either)
    await expect(page.locator('.job-detail')).not.toContainText('None')
  })

  test('the workflow root lists its failed children as links, in the same card the workflow page has', async ({ page }) => {
    await rewriteRpc(page, 'GetWorkflow', (m) => { m.children[2].status = 'failed'; m.children[2].lastError = 'boom: step failed' })
    await page.goto(jobUrl(JOBS.WORKFLOW_ROOT))
    const card = page.getByRole('region', { name: /Also failed in this workflow \(1\)/ })
    await expect(card.getByRole('link')).toHaveAttribute('href', `#/jobs/${JOBS.WORKFLOW_CHILD_3}`)
    await expect(card).toContainText('boom: step failed')
  })
})

test.describe('Job detail: long and hostile content', () => {
  test('a 5,000-character error is collapsed, expands on request, and copies in full', async ({ page, context }) => {
    await context.grantPermissions(['clipboard-read', 'clipboard-write'])
    const long = `panic: ${'x'.repeat(4990)}`
    await rewriteRpc(page, 'GetJob', (m) => { m.job.lastError = long }, isJob(JOBS.FAILED_2))
    await page.goto(jobUrl(JOBS.FAILED_2))
    const box = page.locator('.error-box')
    const shown = async () => (await box.locator('pre').innerText()).length
    await expect(box.locator('pre')).toContainText('panic: xxx')
    expect(await shown()).toBeLessThan(1000)
    await box.getByRole('button', { name: /Show all/ }).click()
    expect(await shown()).toBeGreaterThanOrEqual(long.length)
    await box.getByRole('button', { name: 'Copy error' }).click()
    await expect.poll(() => page.evaluate(() => navigator.clipboard.readText())).toBe(long)
    await noHorizontalScroll(page)
  })

  test('huge arguments (1 MB of JSON, 120,000 lines) expand a window at a time and copy the original', async ({ page, context }) => {
    await context.grantPermissions(['clipboard-read', 'clipboard-write'])
    const huge = JSON.stringify({ items: Array.from({ length: 30_000 }, (_, i) => ({ id: i, name: `item-${i}` })) })
    expect(huge.length).toBeGreaterThan(900_000)
    await rewriteRpc(page, 'GetJob', (m) => { m.job.args = b64(huge) }, isJob(JOBS.COMPLETED_2))
    await page.goto(jobUrl(JOBS.COMPLETED_2))
    const box = page.locator('.args-box')
    const lines = async () => (await box.locator('pre').evaluate((el) => (el.textContent ?? '').split('\n').length))
    await expect(box.locator('pre')).toBeVisible()
    expect(await lines()).toBeLessThanOrEqual(16)

    await box.getByRole('button', { name: /Show all/ }).click()
    expect(await lines()).toBeLessThanOrEqual(1001)
    expect(await lines()).toBeGreaterThan(900)
    await box.getByRole('button', { name: /Show next 1,000 lines/ }).click()
    expect(await lines()).toBeGreaterThan(1900)
    expect(await lines()).toBeLessThanOrEqual(2001)
    // Never the whole document: 120,000 lines are not in the DOM.
    expect(await box.locator('pre').evaluate((el) => (el.textContent ?? '').length)).toBeLessThan(150_000)

    await box.getByRole('button', { name: 'Copy arguments' }).click()
    const copied = await page.evaluate(() => navigator.clipboard.readText())
    expect(copied).toBe(huge)
    await box.getByRole('button', { name: 'Show less' }).click()
    expect(await lines()).toBeLessThanOrEqual(16)
  })

  test('the hard cap holds: stepping to the end never renders more than 10,000 lines, and says so', async ({ page }) => {
    const huge = JSON.stringify({ items: Array.from({ length: 30_000 }, (_, i) => ({ id: i })) })
    await rewriteRpc(page, 'GetJob', (m) => { m.job.args = b64(huge) }, isJob(JOBS.COMPLETED_2))
    await page.goto(jobUrl(JOBS.COMPLETED_2))
    const box = page.locator('.args-box')
    await box.getByRole('button', { name: /Show all/ }).click()
    for (let i = 0; i < 12; i++) {
      const next = box.getByRole('button', { name: /Show next 1,000 lines/ })
      if ((await next.count()) === 0) break
      await next.click()
    }
    await expect(box.getByRole('button', { name: /Show next/ })).toHaveCount(0)
    await expect(box.getByRole('note').last()).toContainText('Copy and Download take the whole text')
    expect(await box.locator('pre').evaluate((el) => (el.textContent ?? '').split('\n').length)).toBeLessThanOrEqual(10_001)
  })

  test('markup in a payload is shown as text and never runs', async ({ page }) => {
    const hostile = '{"x":"<img src=x onerror=\\"window.__pwned=1\\">","y":"<script>window.__pwned=2</script>"}'
    await rewriteRpc(page, 'GetJob', (m) => { m.job.args = b64(hostile); m.job.lastError = '<img src=x onerror="window.__pwned=3">' }, isJob(JOBS.FAILED_2))
    await page.goto(jobUrl(JOBS.FAILED_2))
    await expect(page.locator('.args-box pre')).toContainText('<img src=x')
    await expect(page.locator('.error-box pre')).toContainText('<img src=x')
    await expect(page.locator('.args-box img, .error-box img')).toHaveCount(0)
    // A negative: an injected handler would run on the image's error event, a task or two after render. There is no state
    // to wait for when the right outcome is that nothing happens, so give the event loop a beat before reading.
    await page.waitForTimeout(300)
    expect(await page.evaluate(() => (window as any).__pwned)).toBeUndefined()
  })

  test('a result is shown when the server returns one, and hidden when it does not', async ({ page }) => {
    await rewriteRpc(page, 'GetJob', (m) => { m.job.result = b64('{"sent":true,"id":"m-1"}') }, isJob(JOBS.COMPLETED_2))
    await page.goto(jobUrl(JOBS.COMPLETED_2))
    await expect(page.locator('.result-box pre')).toContainText('"sent": true')
    await page.goto(jobUrl(JOBS.COMPLETED_1))
    await expect(page.locator('.job-detail .header')).toBeVisible()
    await expect(page.locator('.result-box')).toHaveCount(0)
  })

  test('a job with missing fields renders dashes, not "undefined"', async ({ page }) => {
    await rewriteRpc(page, 'GetJob', (m) => { delete m.job.worker; delete m.job.tenant; delete m.job.metadata; delete m.job.args; delete m.job.startedAt }, isJob(JOBS.PENDING_2))
    await page.goto(jobUrl(JOBS.PENDING_2))
    await expect(page.locator('.job-detail .header')).toBeVisible()
    await expect(page.locator('.meta-item', { hasText: 'Worker' }).locator('.value')).toHaveText('—')
    await expect(page.locator('.job-detail')).not.toContainText('undefined')
    await expect(page.locator('.job-detail')).not.toContainText('NaN')
    await expect(page.locator('.job-detail')).not.toContainText('Invalid Date')
  })
})

test.describe('Job detail: states', () => {
  test('a job that does not exist is terminal: one request, no loop', async ({ page }) => {
    const calls = countRpc(page, 'GetJob')
    await page.goto('/#/jobs/does-not-exist')
    await expect(page.getByRole('heading', { level: 1 })).toHaveText('Job not found')
    await expect(page.locator('.page-state[data-kind="missing"]')).toBeVisible()
    await expect(page.getByRole('link', { name: 'Back to jobs' })).toBeVisible()
    await expect(page).toHaveTitle(/Not found/)
    // A negative: "no further request" cannot wait for an event, so it waits past the 3s poll that would have made one.
    await page.waitForTimeout(4500)
    expect(calls.count).toBe(1)
  })

  test('a well-formed id that names no job is not found too, and is read once', async ({ page }) => {
    const calls = countRpc(page, 'GetJob')
    await page.goto('/#/jobs/00000000-0000-4000-8000-000000000000')
    await expect(page.getByRole('heading', { level: 1 })).toHaveText('Job not found')
    // A negative: "no further request" cannot wait for an event, so it waits past the 3s poll that would have made one.
    await page.waitForTimeout(4500)
    expect(calls.count).toBe(1)
  })

  test('a server error shows plain words, keeps the raw text under Details, and Try again re-asks once', async ({ page }) => {
    const calls = countRpc(page, 'GetJob')
    await failRpc(page, 'GetJob', 500, 'internal', 'db is down')
    await page.goto(jobUrl(JOBS.COMPLETED_2))
    await expect(page.locator('.page-state[data-kind="failed"]')).toContainText('The server hit an error.')
    // Said once: no second, raw toast.
    await expect(page.locator('.toast-err')).toHaveCount(0)
    await expect(page.locator('.error-details pre')).toBeHidden()
    await page.locator('.error-details summary').click()
    await expect(page.locator('.error-details pre')).toContainText('db is down')
    // A negative: "no further request" cannot wait for an event, so it waits past the 3s poll that would have made one.
    await page.waitForTimeout(4500)
    expect(calls.count).toBe(1)
    await page.getByRole('button', { name: 'Reload', exact: true }).click()
    await expect.poll(() => calls.count).toBe(2)
  })

  test('an unauthorized read says so', async ({ page }) => {
    await failRpc(page, 'GetJob', 403, 'permission_denied', 'forbidden')
    await page.goto(jobUrl(JOBS.COMPLETED_2))
    await expect(page.locator('.page-state[data-kind="failed"]')).toContainText('You are not allowed to see this job.')
  })

  test('loading shows a skeleton and the title does not move when the job arrives', async ({ page }) => {
    await page.route((url) => new URL(url).pathname.endsWith('/GetJob'), async (route) => {
      await new Promise((r) => setTimeout(r, 900))
      await route.continue()
    })
    await page.goto(jobUrl(JOBS.COMPLETED_2))
    await expect(page.getByLabel('Loading job detail')).toBeVisible()
    const before = await page.getByRole('heading', { level: 1 }).boundingBox()
    await expect(page.locator('.header .status')).toBeVisible()
    const after = await page.getByRole('heading', { level: 1 }).boundingBox()
    expect(after!.y).toBe(before!.y)
  })

  test('a settled job is read once; frozen live updates are respected for a running one', async ({ page }) => {
    await noLiveStream(page)
    const done = countRpc(page, 'GetJob', isJob(JOBS.COMPLETED_2))
    await page.goto(jobUrl(JOBS.COMPLETED_2))
    await expect(page.locator('.header .status')).toHaveText('completed')
    // A negative: a settled job is not polled; 7s is past the 5s safety poll and the 3s running-job poll.
    await page.waitForTimeout(7000)
    expect(done.count).toBe(1)
  })

  test('a running job polls every few seconds, and stops while live updates are frozen', async ({ page }) => {
    await noLiveStream(page)
    const calls = countRpc(page, 'GetJob', isJob(JOBS.RUNNING_1))
    await page.goto(jobUrl(JOBS.RUNNING_1))
    await expect(page.locator('.header .status')).toHaveText('running')
    // Unfrozen: it keeps asking.
    await expect.poll(() => calls.count, { timeout: 9000 }).toBeGreaterThanOrEqual(3)

    await page.getByTestId('live-toggle').click()
    await expect(page.getByTestId('frozen-notice')).toBeVisible()
    // Settle: let a request that was already in flight when the notice showed land before it is counted.
    await page.waitForTimeout(400)
    const frozenAt = calls.count
    // A negative: frozen means no request over a window longer than the 3s poll (and the 5s safety poll).
    await page.waitForTimeout(7000)
    expect(calls.count).toBe(frozenAt)
    await page.getByTestId('frozen-notice').getByRole('button', { name: 'Resume' }).click()
    await expect.poll(() => calls.count, { timeout: 9000 }).toBeGreaterThan(frozenAt)
  })
})

test.describe('Job detail at 375', () => {
  test.use({ viewport: { width: 375, height: 812 } })

  test('no horizontal scroll, and every control is a 44px target', async ({ page }) => {
    await page.goto(jobUrl(JOBS.DEADLETTERED_1))
    await expect(page.locator('.dead-letter-box')).toBeVisible()
    await noHorizontalScroll(page)
    for (const sel of ['.actions .btn-requeue', '.actions .btn-delete', '.header-id .copy-button', '.error-box .copy-button', '.args-box .copy-button']) {
      const box = await page.locator(sel).first().boundingBox()
      expect(box!.height, sel).toBeGreaterThanOrEqual(44)
      expect(box!.width, sel).toBeGreaterThanOrEqual(44 - 4)
    }
  })

  test('the error comes before the metadata', async ({ page }) => {
    await page.goto(jobUrl(JOBS.FAILED_4))
    const error = await page.locator('.error-box').boundingBox()
    const meta = await page.locator('.meta').boundingBox()
    expect(error!.y).toBeLessThan(meta!.y)
  })

  test('long ids and a long error do not widen the page', async ({ page }) => {
    await rewriteRpc(page, 'GetJob', (m) => { m.job.lastError = `x${'y'.repeat(4999)}`; m.job.type = 'AVeryLongJobTypeNameThatKeepsGoing'.repeat(3) }, isJob(JOBS.FAILED_2))
    await page.goto(jobUrl(JOBS.FAILED_2))
    await expect(page.locator('.error-box')).toBeVisible()
    await noHorizontalScroll(page)
  })
})

test.describe('Waterfall: a tree you can read and drive from the keyboard', () => {
  test('the chart is a labelled tree whose name carries the summary sentence', async ({ page }) => {
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(tree(page)).toBeVisible()
    await expect(tree(page)).toHaveAccessibleName(/1 root, 3 children, .*total /)
    await expect(treeItems(page)).toHaveCount(5)
    await expect(page.getByRole('heading', { name: 'Workflow timeline' })).toHaveCount(1)
    const levels = await treeItems(page).evaluateAll((els) => els.map((e) => e.getAttribute('aria-level')))
    expect(levels).toEqual(['1', '2', '3', '3', '3'])
  })

  test('every row says its status in words and with a shape, not by colour alone', async ({ page }) => {
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    const jobRows = treeItems(page).filter({ has: page.locator('.job-label') })
    await expect(jobRows).toHaveCount(4)
    for (let i = 0; i < 4; i++) {
      const row = jobRows.nth(i)
      await expect(row.locator('svg.glyph')).toHaveCount(1)
      await expect(row.locator('.status')).not.toHaveText('')
      await expect(row).toHaveAccessibleName(/(running|pending|completed)/)
    }
  })

  test('arrow keys, Home and End move the one tab stop and the focus ring is visible', async ({ page }) => {
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(treeItems(page)).toHaveCount(5)
    const stops = await treeItems(page).evaluateAll((els) => els.filter((e) => e.getAttribute('tabindex') === '0').length)
    expect(stops).toBe(1)

    await treeItems(page).first().focus()
    await page.keyboard.press('ArrowDown')
    await expect(treeItems(page).nth(1)).toBeFocused()
    await expect(treeItems(page).nth(1)).toHaveCSS('outline-style', 'solid')
    await expect(treeItems(page).nth(1)).toHaveCSS('outline-width', '2px')
    await page.keyboard.press('End')
    await expect(treeItems(page).nth(4)).toBeFocused()
    await page.keyboard.press('ArrowDown')
    await expect(treeItems(page).nth(4)).toBeFocused()
    await page.keyboard.press('Home')
    await expect(treeItems(page).first()).toBeFocused()
    await page.keyboard.press('ArrowUp')
    await expect(treeItems(page).first()).toBeFocused()
    // Still exactly one tab stop, now the focused row.
    const after = await treeItems(page).evaluateAll((els) => els.map((e) => e.getAttribute('tabindex')))
    expect(after).toEqual(['0', '-1', '-1', '-1', '-1'])
  })

  test('Space shows the details panel, Escape closes it and returns focus to the row', async ({ page }) => {
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await treeItems(page).nth(2).focus()
    await page.keyboard.press(' ')
    await expect(treeItems(page).nth(2)).toHaveAttribute('aria-selected', 'true')
    const panel = page.getByRole('complementary', { name: /Details for ProcessItem/ })
    await expect(panel).toBeVisible()
    await expect(panel).toContainText('Identifiers')
    await page.keyboard.press('Escape')
    await expect(panel).toHaveCount(0)
    await expect(treeItems(page).nth(2)).toBeFocused()
    // Escape with nothing open does nothing here (and does not leave the page).
    await page.keyboard.press('Escape')
    await expect(page).toHaveURL(new RegExp(`#/workflows/${JOBS.WORKFLOW_ROOT}$`))
  })

  test('Enter on a job row opens that job; Enter on a fan-out row opens its panel', async ({ page }) => {
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await treeItems(page).nth(1).focus()
    await page.keyboard.press('Enter')
    await expect(page.getByRole('complementary', { name: 'Details for fan-out' })).toBeVisible()
    await treeItems(page).nth(2).focus()
    await page.keyboard.press('Enter')
    await expect(page).toHaveURL(new RegExp(`#/jobs/${JOBS.WORKFLOW_CHILD_1}$`))
  })

  test('the job page marks the job you are on, and the chart opens on it', async ({ page }) => {
    await page.goto(jobUrl(JOBS.WORKFLOW_CHILD_2))
    await expect(page.locator('[role=treeitem][aria-current="true"]')).toHaveCount(1)
    await expect(page.locator('[role=treeitem][aria-current="true"]')).toHaveAttribute('tabindex', '0')
  })

  test('open-ended running bars keep their arrow and dashed tail; fills still resolve through tokens', async ({ page }) => {
    await page.addInitScript(() => localStorage.setItem('blackbox-theme', 'dark'))
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(treeItems(page)).toHaveCount(5)
    expect(await page.locator('[role=tree] .ongoing-marker').count()).toBeGreaterThanOrEqual(2)
    expect(await page.locator('[role=tree] .ongoing-tail').count()).toBeGreaterThanOrEqual(2)
    const fill = await page.locator('[role=tree] .bar.bar-completed').first().evaluate((el) => getComputedStyle(el).fill)
    expect(fill).toBe('rgb(52, 211, 153)')
    // An open-ended bar is capped (about a sixth of the axis at most), however long the job has run.
    const cap = await page.locator('[role=tree] .bar.bar-running').first().evaluate((el) => {
      const svg = el.ownerSVGElement!
      return el.getBoundingClientRect().width / svg.getBoundingClientRect().width
    })
    expect(cap).toBeGreaterThan(0)
    expect(cap).toBeLessThan(0.3)
    const running = await page.locator('[role=tree] .bar.bar-running').first().evaluate((el) => getComputedStyle(el).fill)
    expect(running).toBe('rgb(91, 157, 255)')
  })

  test('the scale says in plain words what it shows, whenever running jobs are cut short', async ({ page }) => {
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(page.getByRole('note').filter({ hasText: 'Scale: finished jobs only. A slanted break' })).toBeVisible()
    await expect(page.getByText(/focused on finished work/i)).toHaveCount(0)
  })

  test('reduced motion stops the running bar animation', async ({ page }) => {
    await page.emulateMedia({ reducedMotion: 'reduce' })
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(treeItems(page)).toHaveCount(5)
    const name = await page.locator('[role=tree] .bar.bar-running').first().evaluate((el) => getComputedStyle(el).animationName)
    expect(name).toBe('none')
  })

  test('a truncated workflow says the timeline is incomplete', async ({ page }) => {
    await rewriteRpc(page, 'GetWorkflow', (m) => { m.truncated = true })
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(page.getByRole('note').filter({ hasText: 'only part of this workflow' })).toBeVisible()
  })
})

test.describe('Workflow: failures, honestly', () => {
  async function withFailedChild(page: Page) {
    await rewriteRpc(page, 'GetWorkflow', (m) => {
      m.children[2].status = 'failed'
      m.children[2].lastError = 'boom: step three failed\n  at worker.go:42'
    })
  }

  test('failed jobs are listed with their first error line; a link jumps to its row; the timeline toggle is the one filter', async ({ page }) => {
    await withFailedChild(page)
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    const panel = page.getByRole('region', { name: /Failed jobs \(1\)/ })
    await expect(panel).toBeVisible()
    await expect(panel.getByRole('link')).toHaveAttribute('href', `#/jobs/${JOBS.WORKFLOW_CHILD_3}`)
    await expect(panel).toContainText('boom: step three failed')
    await expect(panel).not.toContainText('worker.go')
    // One control for "show failed": the timeline's toggle. The strip has no second one.
    await expect(panel.getByRole('button')).toHaveCount(0)
    await expect(page.getByRole('button', { name: /Show failed/ })).toHaveCount(1)

    // The link jumps to the row (selects and focuses it) instead of leaving the page.
    await panel.getByRole('link').click()
    await expect(page).toHaveURL(new RegExp(`#/workflows/${JOBS.WORKFLOW_ROOT}$`))
    await expect(page.locator('[role=treeitem].row-failed')).toBeFocused()
    await expect(page.locator('[role=treeitem].row-failed')).toHaveAttribute('aria-selected', 'true')

    await expect(treeItems(page)).toHaveCount(5)
    const filter = page.getByRole('button', { name: /Show failed only/ })
    await filter.click()
    await expect(treeItems(page)).toHaveCount(3)
    await expect(page.getByRole('button', { name: /Showing failed only/ })).toHaveAttribute('aria-pressed', 'true')
    await page.getByRole('button', { name: /Showing failed only/ }).click()
    await expect(treeItems(page)).toHaveCount(5)
  })

  test('there is no fake "retry failed branches" button: no server call does that', async ({ page }) => {
    await withFailedChild(page)
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(page.getByRole('region', { name: /Failed jobs/ })).toBeVisible()
    await expect(page.getByRole('button', { name: /retry/i })).toHaveCount(0)
  })

  test('the tree sentence counts the failure', async ({ page }) => {
    await withFailedChild(page)
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(tree(page)).toHaveAccessibleName(/1 failed/)
  })

  test('no failures, no failure panel', async ({ page }) => {
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(treeItems(page)).toHaveCount(5)
    await expect(page.getByRole('region', { name: /Failed jobs/ })).toHaveCount(0)
  })
})

test.describe('Workflow: navigation and states', () => {
  test('a child id opens the true root, with a breadcrumb to it and a way back to the child', async ({ page }) => {
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_CHILD_2}`)
    await expect(page.getByRole('heading', { level: 1 })).toHaveText('BatchProcess')
    const crumbs = page.getByRole('navigation', { name: 'Breadcrumb' })
    await expect(crumbs.getByRole('link', { name: /^Workflow / })).toHaveAttribute('href', `#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(page.getByRole('link', { name: 'Open that job' })).toHaveAttribute('href', `#/jobs/${JOBS.WORKFLOW_CHILD_2}`)
    await expect(page.getByRole('link', { name: 'Open root job' })).toHaveAttribute('href', `#/jobs/${JOBS.WORKFLOW_ROOT}`)
    await expect(page.locator('[role=treeitem][aria-current="true"]')).toHaveCount(1)
  })

  test('a workflow that does not exist is terminal: one request, no loop', async ({ page }) => {
    const calls = countRpc(page, 'GetWorkflow')
    await page.goto('/#/workflows/does-not-exist')
    await expect(page.getByRole('heading', { level: 1 })).toHaveText('Workflow not found')
    await expect(page.locator('.page-state[data-kind="missing"]')).toBeVisible()
    await expect(page.getByRole('link', { name: 'Back to workflows' })).toBeVisible()
    // A negative: "no further request" cannot wait for an event, so it waits past the 3s poll that would have made one.
    await page.waitForTimeout(4500)
    expect(calls.count).toBe(1)
  })

  test('a failed first load shows plain words and Try again, without looping', async ({ page }) => {
    const calls = countRpc(page, 'GetWorkflow')
    await failRpc(page, 'GetWorkflow', 500, 'internal', 'db is down')
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(page.locator('.page-state[data-kind="failed"]')).toContainText('The server hit an error.')
    // A negative: "no further request" cannot wait for an event, so it waits past the 3s poll that would have made one.
    await page.waitForTimeout(4500)
    expect(calls.count).toBe(1)
    await page.getByRole('button', { name: 'Reload', exact: true }).click()
    await expect.poll(() => calls.count).toBe(2)
  })

  test('deleting a workflow needs the typed word and is cancellable', async ({ page }) => {
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await page.getByRole('button', { name: 'Delete workflow' }).click()
    const dialog = page.getByRole('dialog')
    await expect(dialog).toContainText('Delete this workflow and its 3 child jobs?')
    await expect(dialog).toContainText('checkpoints')
    await expect(dialog.getByRole('button', { name: 'Delete', exact: true })).toBeDisabled()
    await page.keyboard.press('Escape')
    await expect(dialog).toHaveCount(0)
    await expect(page).toHaveURL(new RegExp(`#/workflows/${JOBS.WORKFLOW_ROOT}$`))
  })

  test('the Workflows list names every segment in words, not only in colours', async ({ page }) => {
    await page.goto('/#/workflows')
    const card = page.locator(`.workflow-card[href="#/workflows/${JOBS.WORKFLOW_ROOT}"]`)
    await expect(card).toBeVisible()
    await expect(card.locator('.progress-text')).toContainText('1/3 completed')
    await expect(card.locator('.progress-text')).toContainText('2 in progress')
    // The roll-up cannot split running from pending, so the card does not claim to.
    await expect(card.locator('.progress-text')).not.toContainText('running')
    await expect(card.getByRole('progressbar')).toHaveAccessibleName('1/3 completed, 2 in progress')
  })

  test('a roll-up that reports more jobs than the total is clamped and says so', async ({ page }) => {
    await rewriteRpc(page, 'ListWorkflows', (m) => {
      for (const w of m.workflows) { w.totalJobs = 4; w.completedJobs = 4; w.failedJobs = 3; w.runningJobs = 2 }
    })
    await page.goto('/#/workflows')
    const card = page.locator('.workflow-card').first()
    await expect(card.locator('.progress-text')).toContainText('counts exceed total')
    const widths = await card.locator('.progress-bar .bar').evaluateAll((els) => els.map((e) => e.getBoundingClientRect().width))
    const track = await card.locator('.progress-bar').evaluate((e) => e.getBoundingClientRect().width)
    expect(widths.reduce((a, b) => a + b, 0)).toBeLessThanOrEqual(track + 1)
  })
})

test.describe('Waterfall at 375: a stacked list, nothing scrolls sideways', () => {
  test.use({ viewport: { width: 375, height: 812 } })

  test('the chart becomes a list with duration bars and the page does not scroll sideways', async ({ page }) => {
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(treeItems(page)).toHaveCount(5)
    await expect(page.locator('[role=tree] .timeline svg')).toHaveCount(0)
    expect(await page.locator('[role=tree] .track').count()).toBe(4)
    await noHorizontalScroll(page)
    const scroller = await page.locator('.gantt-scroll').evaluate((el) => el.scrollWidth - el.clientWidth)
    expect(scroller).toBeLessThanOrEqual(0)
  })

  test('each row is a 44px target and the keyboard model still works', async ({ page }) => {
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(treeItems(page)).toHaveCount(5)
    const link = page.locator('[role=tree] .job-link').first()
    expect((await link.boundingBox())!.height).toBeGreaterThanOrEqual(44)
    await treeItems(page).first().focus()
    await page.keyboard.press('ArrowDown')
    await expect(treeItems(page).nth(1)).toBeFocused()
  })

  test('tapping a row opens its panel; the panel is readable without sideways scroll', async ({ page }) => {
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await treeItems(page).nth(2).click({ position: { x: 20, y: 8 } })
    await expect(page.getByRole('complementary', { name: /Details for ProcessItem/ })).toBeVisible()
    await noHorizontalScroll(page)
    const close = page.getByRole('button', { name: 'Close details' })
    expect((await close.boundingBox())!.height).toBeGreaterThanOrEqual(44)
  })

  test('the workflow header controls are 44px targets', async ({ page }) => {
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(treeItems(page)).toHaveCount(5)
    expect((await page.getByRole('button', { name: 'Delete workflow' }).boundingBox())!.height).toBeGreaterThanOrEqual(44)
    await noHorizontalScroll(page)
  })
})

test.describe('Light theme parity', () => {
  test('job detail and the timeline render in the light theme with the light token fills', async ({ page }) => {
    await page.addInitScript(() => localStorage.setItem('blackbox-theme', 'light'))
    await page.goto(`/#/workflows/${JOBS.WORKFLOW_ROOT}`)
    await expect(treeItems(page)).toHaveCount(5)
    const fill = await page.locator('[role=tree] .bar.bar-completed').first().evaluate((el) => getComputedStyle(el).fill)
    expect(fill).toBe('rgb(10, 115, 80)')
    await page.goto(jobUrl(JOBS.FAILED_4))
    await expect(page.locator('.error-box .cause')).toHaveCSS('color', 'rgb(196, 34, 34)')
  })
})
