import { test, expect, type Page } from '@playwright/test'
import { pager } from './helpers/pager'

// I3 bulk actions. These mutate seeded jobs, so the file name sorts last: every
// spec that counts rows has already run against the pristine seed.

const RPC = '/jobs.v1.JobsService'
const rows = (page: Page) => page.locator('.jobs-table tbody tr.job-row')
const box = (page: Page, i: number) => rows(page).nth(i).locator('input[type="checkbox"]')
const count = (page: Page) => page.getByTestId('bulk-count')

async function open(page: Page, hash: string) {
  await page.goto(hash)
  await expect(rows(page).first()).toBeVisible({ timeout: 10_000 })
  await expect(page.locator('.skeleton-row')).toHaveCount(0)
}

test.describe('Jobs: bulk selection', () => {
  test('shift-click selects a range; the header box selects the page; the bar announces politely', async ({ page }) => {
    await open(page, '/#/jobs?all=1')
    await box(page, 1).check()
    await box(page, 3).click({ modifiers: ['Shift'] })
    await expect(count(page)).toContainText('3')
    for (const i of [1, 2, 3]) await expect(box(page, i)).toBeChecked()
    await expect(box(page, 0)).not.toBeChecked()
    await expect(page.getByTestId('bulk-announcer')).toHaveText(/^3 jobs.* selected$/)
    await expect(page.getByTestId('bulk-announcer')).toHaveAttribute('aria-live', 'polite')

    await page.getByLabel('Select all jobs on this page').check()
    const onPage = await rows(page).count()
    await expect(count(page)).toContainText(String(onPage))
    await page.getByLabel('Select all jobs on this page').uncheck()
    await expect(page.getByTestId('bulk-bar')).toHaveCount(0)
  })

  test('"select all N matching" is offered only with a known count, and selects everything matching', async ({ page }) => {
    await open(page, '/#/jobs?all=1')
    await expect(page.getByRole('button', { name: /Select all \d+ matching/ })).toHaveCount(0)
    await page.getByLabel('Select all jobs on this page').check()
    const all = page.getByRole('button', { name: /Select all (\d+) matching/ })
    await expect(all).toBeVisible()
    const total = Number(/(\d+)/.exec((await all.textContent())!)![1])
    expect(total).toBeGreaterThan(await rows(page).count())
    await all.click()
    await expect(count(page)).toContainText(`${total}`)
    await expect(count(page)).toContainText('all matching')
    await expect(page.getByTestId('bulk-bar')).toHaveAttribute('title', /\d+ matching at \d\d:\d\d:\d\d/)
  })

  test('selection is cleared, and says so, when a filter changes', async ({ page }) => {
    await open(page, '/#/jobs?all=1')
    await box(page, 0).check()
    await expect(count(page)).toContainText('1')
    await page.getByLabel('Filter by status').selectOption('pending')
    await expect(page.getByTestId('bulk-bar')).toHaveCount(0)
    await expect(page.getByTestId('bulk-announcer')).toHaveText('Selection cleared because the list changed.')
  })

  test('selection survives a live refresh and is pruned when a selected job leaves the list', async ({ page }) => {
    await open(page, '/#/jobs?status=pending')
    await expect(page.getByTestId('live-toggle')).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    const ids = await rows(page).evaluateAll((els) => els.slice(0, 3).map((e) => (e as HTMLElement).dataset.jobId!))
    await box(page, 0).check()
    await box(page, 1).check()
    await expect(count(page)).toContainText('2')

    // Another job leaves the list: the event refreshes it, the selection stays.
    await page.request.post(`${RPC}/PauseJob`, { data: { id: ids[2] } })
    await expect(page.locator(`tr[data-job-id="${ids[2]}"]`)).toHaveCount(0, { timeout: 3000 })
    await expect(count(page)).toContainText('2')
    await expect(box(page, 0)).toBeChecked()

    // A selected job leaves: it is dropped from the selection.
    await page.request.post(`${RPC}/PauseJob`, { data: { id: ids[1] } })
    await expect(page.locator(`tr[data-job-id="${ids[1]}"]`)).toHaveCount(0, { timeout: 3000 })
    await expect(count(page)).toContainText('1')
    for (const id of [ids[1], ids[2]]) await page.request.post(`${RPC}/ResumeJob`, { data: { id } })
  })
})

test.describe('Jobs: stale selection', () => {
  test('a select-all selection that the list moved under is announced once, and acting waits', async ({ page }) => {
    await open(page, '/#/jobs?all=1')
    await expect(page.getByTestId('live-toggle')).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    await page.getByLabel('Select all jobs on this page').check()
    await page.getByRole('button', { name: /Select all \d+ matching/ }).click()
    await expect(count(page)).toContainText('all matching')
    // A job leaves the matching set (deleted behind the reader's back): the event refreshes the list
    // and the selection can no longer be trusted.
    const listed = await page.request.post(`${RPC}/ListJobs`, { data: { status: 'completed', type: 'ProcessOrder', limit: 1 } })
    const gone: string = (await listed.json()).jobs?.[0]?.id ?? ''
    expect(gone).not.toBe('')
    const del = await page.request.post(`${RPC}/DeleteJob`, { data: { id: gone } })
    expect(del.ok(), await del.text()).toBe(true)
    // The delete RPC emits no live event, so ask for the resync that pause then resume sends.
    await page.getByTestId('live-toggle').click()
    await page.getByTestId('live-toggle').click()
    await expect(page.getByRole('button', { name: 'Select all again' })).toBeVisible({ timeout: 4000 })
    await expect(page.getByTestId('bulk-bar').locator('[role="alert"]')).toHaveCount(0)
    await expect(page.getByTestId('bulk-announcer')).toContainText('The list changed since the selection was taken')
    await expect(page.locator('.bulk-delete')).toBeDisabled()
    await expect(page.locator('.bulk-retry')).toBeDisabled()
  })
})

test.describe('Jobs: bulk actions', () => {
  test('Retry says why it is unavailable when nothing selected can be retried', async ({ page }) => {
    await open(page, '/#/jobs?status=running')
    await box(page, 0).check()
    await box(page, 1).check()
    await expect(page.locator('.bulk-retry')).toBeDisabled()
    // The reason is a tooltip on the disabled button and a short visible hint; the prose is on demand.
    await expect(page.getByTestId('retry-wrap')).toHaveAttribute('title', /Only failed or cancelled jobs can be retried/)
    await expect(page.getByRole('button', { name: /^Retry unavailable/ })).toBeVisible()
    await expect(page.getByTestId('retry-reason')).toHaveCount(0)
    await page.getByRole('button', { name: /^Retry unavailable/ }).click()
    await expect(page.getByTestId('retry-reason')).toContainText('Only failed or cancelled jobs can be retried')
    await expect(page.locator('.bulk-delete')).toBeEnabled()
  })

  test('a delete the server refuses is reported in plain language, and the selection is spent', async ({ page }) => {
    // Sub-jobs of a workflow that is still running: the real server skips them, with its own reason.
    await open(page, '/#/jobs?status=completed&type=ProcessItem')
    await box(page, 0).check()
    await page.locator('.bulk-delete').click()
    const dialog = page.getByRole('dialog')
    await dialog.getByRole('textbox').fill('1')
    await dialog.getByRole('button', { name: 'Delete 1' }).click()
    const result = page.getByTestId('bulk-result')
    await expect(result).toContainText('Result of: Delete 1 selected job')
    await expect(result).toContainText('0 deleted, 1 skipped')
    // Never a dead end: the next actions are right there.
    await expect(result.getByRole('link', { name: 'View workflows' })).toBeVisible()
    await expect(result.getByRole('button', { name: 'Dismiss', exact: true })).toBeVisible()
    await result.getByText(/Why was|Why were/).click()
    await expect(result.locator('li .reason')).toContainText('Part of a workflow that is still running')
    await expect(result.locator('li .reason')).not.toContainText('internal error')
    await expect(page.getByTestId('bulk-bar')).toHaveCount(0)
    await expect(page.getByTestId('bulk-announcer')).toHaveText('0 deleted, 1 skipped')
    await result.getByRole('button', { name: 'Dismiss result' }).click()
    await expect(result).toHaveCount(0)
  })

  test('bulk retry sends the selected ids and reports the count the server returns', async ({ page }) => {
    // The shared seed's retryable jobs are purged by earlier specs, so this pins the UI contract
    // (ids out, count in) with the response stubbed; the real server path is the skipped-reasons test above.
    let sent: string[] = []
    await page.route(`**${RPC}/BulkRetryJobs`, async (route) => {
      sent = JSON.parse(route.request().postData() ?? '{}').ids
      await route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ count: 2 }) })
    })
    // Rows are relabelled failed so Retry applies; the bulk call itself is stubbed above.
    await page.route('**/ListJobs', async (route) => {
      const res = await route.fetch()
      const body = await res.json()
      for (const j of body.jobs ?? []) j.status = 'failed'
      await route.fulfill({ response: res, json: body })
    })
    await open(page, '/#/jobs?status=running')
    const ids = await rows(page).evaluateAll((els) => els.slice(0, 2).map((e) => (e as HTMLElement).dataset.jobId!))
    await box(page, 0).check()
    await box(page, 1).check()
    await page.locator('.bulk-retry').click()
    await expect(page.getByTestId('bulk-result')).toContainText('2 retried')
    await expect(page.getByTestId('bulk-result')).not.toContainText('skipped')
    expect(sent.sort()).toEqual(ids.sort())
    await expect(page.getByTestId('bulk-bar')).toHaveCount(0)
  })

  test('bulk delete needs the typed count, then reports what was deleted', async ({ page }) => {
    // Standalone jobs only: the server skips fan-out sub-jobs of a live parent, and that has its own test.
    await open(page, '/#/jobs?status=completed&type=ProcessOrder')
    const before = Number(/of (\d+)/.exec((await pager(page, 'bottom').getByTestId('pager-range').textContent())!)![1])
    await box(page, 0).check()
    await box(page, 1).check()
    await page.locator('.bulk-delete').click()
    const dialog = page.getByRole('dialog')
    await expect(dialog).toContainText('Delete 2 completed jobs permanently')
    const confirm = dialog.getByRole('button', { name: 'Delete 2' })
    await expect(confirm).toBeDisabled()
    await dialog.getByRole('textbox').fill('DELETE')
    await expect(confirm).toBeDisabled()
    await dialog.getByRole('textbox').fill('2')
    await expect(confirm).toBeEnabled()
    await confirm.click()
    await expect(page.getByTestId('bulk-result')).toContainText('2 deleted')
    await expect(pager(page, 'bottom')).toContainText(`of ${before - 2}`)
    await expect(pager(page, 'top')).toContainText(`of ${before - 2}`)
  })

  test('with live updates frozen, the delete confirm says when the list was frozen', async ({ page }) => {
    await open(page, '/#/jobs?status=completed')
    await expect(page.getByTestId('live-toggle')).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    await page.getByTestId('live-toggle').click()
    await expect(page.getByTestId('live-toggle')).toHaveAttribute('data-mode', 'paused')
    await box(page, 0).check()
    await page.locator('.bulk-delete').click()
    await expect(page.getByRole('dialog')).toContainText(/frozen at \d\d:\d\d:\d\d/)
    await page.getByRole('dialog').getByRole('button', { name: 'Cancel' }).click()
    await expect(page.getByRole('dialog')).toHaveCount(0)
    await page.getByTestId('live-toggle').click()
  })
})
