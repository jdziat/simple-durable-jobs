import { test, expect, type Locator, type Page } from '@playwright/test'
import { rewriteRpc } from './helpers/rpc'

async function routeExtraQueueStatuses(page: Page) {
  await page.route(url => new URL(url).pathname === '/jobs.v1.JobsService/ListQueues', async route => {
    const response = await route.fetch()
    const body = await response.json()
    const message = body.result ?? body
    message.queues = message.queues.map((queue: Record<string, unknown>, index: number) => ({
      ...queue,
      retrying: index === 0 ? '1' : '0',
      waiting: index === 0 ? '1' : index === 1 ? '1' : '0',
      cancelled: index === 0 ? '1' : '0',
    }))
    const headers = { ...response.headers(), 'content-type': 'application/json' }
    delete headers['content-length']
    await route.fulfill({ status: response.status(), headers, body: JSON.stringify(body) })
  })
}

// I5: the row's secondary actions live behind one menu; this opens it for a queue.
async function openMenu(row: Locator, queue: string) {
  await row.getByRole('button', { name: `More actions for queue ${queue}` }).click()
}

test.describe('Queues Page', () => {
  test.beforeEach(async ({ page }) => {
    await page.goto('/#/queues')
    await page.waitForSelector('.queues-table', { timeout: 10000 })
  })

  test('shows queues heading', async ({ page }) => {
    await expect(page.getByRole('heading', { level: 1 })).toHaveText('Queues')
  })

  test('shows default and emails queues', async ({ page }) => {
    const table = page.locator('.queues-table')
    await expect(table.getByText('default')).toBeVisible()
    await expect(table.getByText('emails')).toBeVisible()
  })

  test('shows queue counts', async ({ page }) => {
    const rows = page.locator('.queues-table tbody tr')
    await expect(rows).toHaveCount(2)

    // .num is deliberately limited to numeric count cells (open work, pending, running, paused jobs, failed, total); the failure
    // rate, backlog-age and mix cells are not .num. The other statuses are in the Mix tooltip and the footer.
    const firstRow = rows.first()
    const cells = firstRow.locator('.num')
    const cellCount = await cells.count()
    expect(cellCount).toBe(6)
  })

  test('shows honest queue telemetry columns', async ({ page }) => {
    const firstRow = page.locator('.queues-table tbody tr').first()
    await expect(firstRow.locator('.mix-bar')).toBeVisible()
    await expect(firstRow.locator('.age-heat')).toBeVisible()
    await expect(firstRow.locator('.age-heat')).not.toHaveText('—')
  })

  test('backlog age has no stale data-gap title', async ({ page }) => {
    const firstRow = page.locator('.queues-table tbody tr').first()
    await expect(firstRow.locator('.data-gap')).toHaveCount(0)
    await expect(firstRow.locator('[title="QueueStats does not expose oldest queued job age."]')).toHaveCount(0)
  })

  test('default queue shows non-empty backlog age', async ({ page }) => {
    const row = page.locator('.queues-table tbody tr', { hasText: 'default' })
    await expect(row.locator('.age-heat')).toBeVisible()
    await expect(row.locator('.age-heat')).toContainText('ago')
  })

  test('emails queue shows non-empty backlog age', async ({ page }) => {
    const row = page.locator('.queues-table tbody tr', { hasText: 'emails' })
    await expect(row.locator('.age-heat')).toBeVisible()
    await expect(row.locator('.age-heat')).toContainText('ago')
  })

  test('summary shows queue count', async ({ page }) => {
    await expect(page.locator('.summary')).toContainText('2 of 2 queues')
  })

  test('filter by name works', async ({ page }) => {
    await page.locator('.filters input').fill('emails')
    await page.waitForTimeout(300)
    const rows = page.locator('.queues-table tbody tr')
    await expect(rows).toHaveCount(1)
    await expect(page.locator('.summary')).toContainText('1 of 2 queues')
  })

  test('filter with no matches shows empty state', async ({ page }) => {
    await page.locator('.filters input').fill('missing-queue')
    await expect(page.locator('.queues-table tbody tr')).toHaveCount(0)
    await expect(page.locator('.empty')).toContainText('No queues')
  })

  test('clicking a queue row opens filtered jobs', async ({ page }) => {
    await page.locator('.queues-table tbody tr', { hasText: 'emails' }).click()
    await expect(page).toHaveURL(/#\/jobs\?queue=emails/)
  })

  test('pause queue button is visible', async ({ page }) => {
    const pauseBtn = page.locator('.btn-pause-queue').first()
    await expect(pauseBtn).toBeVisible()
    // One word on screen, the queue it acts on in the accessible name (label-in-name: the name starts with it).
    await expect(pauseBtn).toHaveText('Pause')
    await expect(pauseBtn).toHaveAccessibleName(/^Pause queue \w+/)
  })

  test('the Mix bar names every segment with its count (a snapshot, not a time series)', async ({ page }) => {
    await expect(page.locator('.queues-table thead')).toContainText('Mix')
    await expect(page.locator('.queues-table thead')).not.toContainText('Composition')
    const defaultRow = page.locator('.queues-table tbody tr', { hasText: 'default' })
    await expect(defaultRow.locator('.mix-bar')).toHaveAttribute('title', /\d+ failed.*\d+ pending.*\d+ completed/)
    await expect(defaultRow.locator('.mix-bar')).toHaveAttribute('aria-label', /^Mix: /)
  })

  test('totals footer is visible', async ({ page }) => {
    const totals = page.locator('.totals-footer')
    await expect(totals).toBeVisible()
    await expect(totals).toContainText('All queues')
  })

  test('totals footer includes all status buckets', async ({ page }) => {
    const totals = page.locator('.totals-footer')
    await expect(totals).toContainText('pending')
    await expect(totals).toContainText('running')
    await expect(totals).toContainText('completed')
    await expect(totals).toContainText('failed')
    await expect(totals).toContainText('retrying')
    await expect(totals).toContainText('waiting')
    await expect(totals).toContainText('paused')
    await expect(totals).toContainText('cancelled')
    await expect(totals).toContainText('total')
  })

  test('totals footer shows retrying waiting and cancelled counts', async ({ page }) => {
    await routeExtraQueueStatuses(page)
    await page.reload()
    await page.waitForSelector('.queues-table', { timeout: 10000 })

    const totals = page.locator('.totals-footer')
    await expect(totals).toContainText('1 retrying')
    await expect(totals).toContainText('2 waiting')
    await expect(totals).toContainText('1 cancelled')
  })

  test('default queue exposes purge completed when completed jobs exist', async ({ page }) => {
    const defaultRow = page.locator('.queues-table tbody tr', { hasText: 'default' })
    await openMenu(defaultRow, 'default')
    await expect(defaultRow.locator('.btn-purge-secondary')).toHaveText('Purge completed')
  })

  test('queue rows keep stable count cell contract', async ({ page }) => {
    const rows = page.locator('.queues-table tbody tr')
    await expect(rows.first().locator('.num')).toHaveCount(6)
    await expect(rows.nth(1).locator('.num')).toHaveCount(6)
  })

  test('queue status badge is absent before pause', async ({ page }) => {
    await expect(page.locator('.badge-paused')).toHaveCount(0)
  })

  test('actions stop row navigation', async ({ page }) => {
    await page.locator('.btn-pause-queue').first().click()
    await expect(page).toHaveURL(/#\/queues$/)
    await page.locator('.btn-resume-queue').first().click()
    await expect(page.locator('.btn-pause-queue').first()).toBeVisible()
  })

  test('pause then resume a queue', async ({ page }) => {
    // Click pause on the first queue
    const pauseBtn = page.locator('.btn-pause-queue').first()
    await pauseBtn.click()
    await page.waitForTimeout(1000)

    // Should now show "Paused" badge and Resume button
    await expect(page.locator('.badge-paused').first()).toBeVisible()
    await expect(page.locator('.status-paused.badge-paused').first()).toBeVisible()
    const resumeBtn = page.locator('.btn-resume-queue').first()
    await expect(resumeBtn).toBeVisible()

    // Resume the queue
    await resumeBtn.click()
    await page.waitForTimeout(1000)

    // Badge should be gone, Pause button should be back
    await expect(page.locator('.btn-pause-queue').first()).toBeVisible()
  })

  test('purge failed button visible when queue has failed jobs', async ({ page }) => {
    const defaultRow = page.locator('.queues-table tbody tr', { hasText: 'default' })
    // The menu is closed at rest, so the item is not in the page until it is opened. (This used to be
    // guarded by `if (count > 0)`, which a closed menu would have turned into a test that asserts nothing.)
    await expect(defaultRow.locator('.btn-purge')).toHaveCount(0)
    await openMenu(defaultRow, 'default')
    await expect(defaultRow.locator('.btn-purge')).toHaveText('Purge failed')
    await expect(defaultRow.locator('.btn-purge')).toBeEnabled()
    await expect(defaultRow.getByRole('menuitem')).toHaveCount(3)
  })

  test('purge failed is absent when the queue has no failed jobs', async ({ page }) => {
    // Pinned: no failures, some completed jobs (other specs may have changed the shared seed).
    await rewriteRpc(page, 'ListQueues', (m) => {
      const i = m.queues.findIndex((q: { name: string }) => q.name === 'emails')
      m.queues[i] = { ...m.queues[i], failed: '0', completed: '5' }
    })
    await page.reload()
    await page.waitForSelector('.queues-table', { timeout: 10000 })
    const emailsRow = page.locator('.queues-table tbody tr', { hasText: 'emails' })
    await expect(emailsRow.locator('[data-col="failed"]')).toHaveText('0')
    await openMenu(emailsRow, 'emails')
    await expect(emailsRow.locator('.btn-purge')).toHaveCount(0)
    await expect(emailsRow.locator('.btn-retry-failed')).toHaveCount(0)
    // The completed purge is still offered: the menu is not empty, it just has no failed item.
    await expect(emailsRow.getByRole('menuitem')).toHaveText(['Purge completed'])
  })

  test('purge failed uses typed blast-radius confirmation', async ({ page }) => {
    const defaultRow = page.locator('.queues-table tbody tr', { hasText: 'default' })
    const failedText = await defaultRow.locator('[data-col="failed"]').innerText()
    const failedCount = Number(failedText.trim())
    // This mutates the shared e2e server. The precondition guard keeps the test
    // explicit about requiring seeded failed jobs before it consumes them.
    expect(failedCount).toBeGreaterThan(0)

    await openMenu(defaultRow, 'default')
    await defaultRow.locator('.btn-purge').click()
    const dialog = page.getByRole('dialog')
    await expect(dialog).toBeVisible()
    await expect(dialog).toContainText(`This permanently deletes ${failedCount} failed jobs from "default". This cannot be undone.`)

    await dialog.getByRole('textbox').fill('default')
    await dialog.getByRole('button', { name: /Purge failed/i }).click()
    await expect(page.locator('.toast-ok').filter({ hasText: `deleted ${failedCount} failed jobs` }).first()).toBeVisible()
  })
})
