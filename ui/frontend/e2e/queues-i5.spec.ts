import { expect, test, type Locator, type Page } from '@playwright/test'
import { icons } from '../src/lib/icons'
import { countRpc, failRpc, noLiveStream, rewriteRpc } from './helpers/rpc'

// I5 Queues: one-line rows, one primary action, the rest behind a menu, no red at rest.
// Named so it sorts before queues.spec.ts, which purges the seeded failures; every mutation
// here (retry, purge) is stubbed, so the shared seed is left as it was found.

const QUEUES = '/#/queues'
/** Patch one queue BY NAME: the order the server lists queues in is not part of its contract. */
function patchQueue(m: { queues: { name: string }[] }, name: string, over: Record<string, unknown>) {
  const i = m.queues.findIndex((q) => q.name === name)
  m.queues[i] = { ...m.queues[i], ...over }
}
const row = (page: Page, name: string) => page.locator('.queues-table tbody tr', { hasText: name })
const trigger = (r: Locator, name: string) => r.getByRole('button', { name: `More actions for queue ${name}` })

async function open(page: Page, url = QUEUES) {
  await page.goto(url)
  await expect(page.locator('.queues-table, .cards .card').first()).toBeVisible({ timeout: 10_000 })
}

async function token(page: Page, name: string) {
  return page.evaluate((n) => {
    const probe = document.createElement('i')
    probe.style.color = `var(${n})`
    document.body.append(probe)
    const color = getComputedStyle(probe).color
    probe.remove()
    return color
  }, name)
}

/**
 * A pinned fleet, so these specs do not depend on what earlier specs did to the shared seed (job-detail specs retry
 * and delete jobs): `default` has 7 failed (2 dead-lettered) and 8 completed; `emails` has none failed and 5 completed.
 * A test that rewrites ListQueues itself stacks on top of this (it reads the real server, by name).
 */
test.beforeEach(async ({ page }) => {
  await rewriteRpc(page, 'ListQueues', (m) => {
    patchQueue(m, 'default', { failed: '7', completed: '8', pending: '4', running: '4', paused: '1', retrying: '0', waiting: '0', cancelled: '0', isPaused: false, oldestPendingAt: new Date(Date.now() - 2 * 3600_000).toISOString() })
    patchQueue(m, 'emails', { failed: '0', completed: '5', pending: '2', running: '1', paused: '0', retrying: '0', waiting: '0', cancelled: '0', isPaused: false, oldestPendingAt: new Date(Date.now() - 7 * 60_000).toISOString() })
  })
  await page.route('**/jobs.v1.JobsService/ListJobs', async (route) => {
    const req = route.request().postDataJSON() ?? {}
    if (req.status !== 'failed' || req.queue !== 'default') return route.continue()
    const jobs = Array.from({ length: 7 }, (_, i) => ({
      id: `00000000-0000-4000-8000-0000000000${String(i + 10)}`, type: 'SendEmail', queue: 'default', status: 'failed', attempt: 3, maxRetries: 3,
      createdAt: new Date(Date.now() - (i + 1) * 3600_000).toISOString(), ...(i < 2 ? { deadLetteredAt: new Date(Date.now() - i * 60_000).toISOString() } : {}),
    }))
    await route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ jobs, total: '7', page: 1 }) })
  })
})

test.describe('Queues: rows', () => {
  test('a row is one line, about 48px, with the actions inside the viewport', async ({ page }) => {
    await page.setViewportSize({ width: 1280, height: 800 })
    await open(page)
    for (const r of await page.locator('.queues-table tbody tr').all()) {
      const box = (await r.boundingBox())!
      expect(box.height).toBeGreaterThanOrEqual(44)
      expect(box.height).toBeLessThanOrEqual(56)
      const actions = (await r.locator('.actions').boundingBox())!
      expect(actions.x + actions.width).toBeLessThanOrEqual(1280)
      const pause = (await r.locator('.actions .btn').boundingBox())!
      const more = (await r.locator('.overflow-trigger').boundingBox())!
      expect(Math.abs(pause.y + pause.height / 2 - (more.y + more.height / 2))).toBeLessThanOrEqual(6)
    }
  })

  test('columns: name with a state, counts, failure rate, oldest pending, Mix, total, actions', async ({ page }) => {
    await open(page)
    await expect(page.locator('.queues-table thead th')).toHaveText(['Queue', 'Open work', 'Pending', 'Running', 'Paused jobs', 'Failed', 'Fail rate · lifetime', 'Oldest pending', 'MixKey[\\s\\S]*', 'Total', 'Actions'].map((label) => new RegExp(`^${label}\\s*$`)))
    await expect(row(page, 'default').locator('.queue-name')).toContainText('active')
  })

  test('the failure rate is failed over finished, and a queue that finished nothing shows a dash', async ({ page }) => {
    await rewriteRpc(page, 'ListQueues', (m) => {
      patchQueue(m, 'default', { failed: '1', completed: '3', cancelled: '0' })
      patchQueue(m, 'emails', { failed: '0', completed: '0', cancelled: '0' })
    })
    await open(page)
    await expect(row(page, 'default').locator('td.rate')).toHaveText(/^25\.0%\s*1 \/ 4$/)
    await expect(row(page, 'emails').locator('td.rate')).toHaveText('—')
  })

  test('zeros are quiet; only a failed count is danger', async ({ page }) => {
    await open(page)
    const danger = await token(page, '--sig-danger')
    const quiet = await token(page, '--fg-secondary')
    const failing = row(page, 'default').locator('[data-col="failed"]')
    const clean = row(page, 'emails').locator('[data-col="failed"]')
    await expect(failing).toHaveClass(/danger/)
    expect(await failing.evaluate((e) => getComputedStyle(e).color)).toBe(danger)
    expect(await clean.evaluate((e) => getComputedStyle(e).color)).toBe(quiet)
    await expect(clean).toHaveText('0')
  })

  test('the default order puts the failing queue first; no column claims to be sorted', async ({ page }) => {
    await open(page)
    await expect(page.locator('.queues-table tbody tr').first()).toContainText('default')
    for (const th of await page.locator('.queues-table thead th[aria-sort]').all()) await expect(th).toHaveAttribute('aria-sort', 'none')
    await expect(page.locator('.queues-table .sort-caret:not(:empty)')).toHaveCount(0)
  })

  test('the Mix bar counts every status of the queue in its name', async ({ page }) => {
    await rewriteRpc(page, 'ListQueues', (m) => {
      patchQueue(m, 'default', { failed: '3', pending: '12', running: '0', completed: '40', retrying: '0', paused: '0', waiting: '0', cancelled: '0' })
    })
    await open(page)
    const bar = row(page, 'default').locator('.mix-bar')
    await expect(bar).toHaveAccessibleName('Mix: 3 failed, 12 pending, 40 completed')
    await expect(bar.locator('.seg')).toHaveCount(3)
  })

  test('a count is a link to the filtered Jobs list; the name opens the queue; a zero is not a link', async ({ page }) => {
    await open(page)
    const r = row(page, 'default')
    await expect(r.locator('[data-col="failed"]')).toHaveAttribute('href', '#/jobs?status=failed&queue=default')
    await expect(r.locator('[data-col="pending"]')).toHaveAttribute('href', '#/jobs?status=pending&queue=default')
    await expect(r.locator('.queue-link')).toHaveAttribute('href', '#/jobs?queue=default')
    await expect(row(page, 'emails').locator('[data-col="failed"]')).not.toHaveAttribute('href', /.*/)
    await r.locator('[data-col="failed"]').click()
    await expect(page).toHaveURL(/#\/jobs\?status=failed&queue=default/)
  })
})

test.describe('Queues: a paused queue', () => {
  const old = () => new Date(Date.now() - 3 * 3600_000).toISOString()

  test('says "Queue paused", offers Resume, and flags a backlog that grows while nothing claims it', async ({ page }) => {
    await rewriteRpc(page, 'ListQueues', (m) => { patchQueue(m, 'emails', { isPaused: true, pending: '5', oldestPendingAt: old() }) })
    await open(page)
    const r = row(page, 'emails')
    await expect(r.locator('.badge-paused')).toHaveText('Queue paused')
    await expect(r.locator('.status-paused.badge-paused')).toBeVisible()
    await expect(r.locator('.growing')).toHaveText('backlog growing')
    await expect(r.locator('.btn-resume-queue')).toHaveAccessibleName('Resume queue emails')
    await expect(r.locator('.btn-pause-queue')).toHaveCount(0)
  })

  test('its oldest-pending age heats like any queue\'s: an old backlog behind a pause is visible', async ({ page }) => {
    await rewriteRpc(page, 'ListQueues', (m) => { patchQueue(m, 'emails', { isPaused: true, pending: '5', oldestPendingAt: old() }) })
    await open(page)
    await expect(row(page, 'emails').locator('.age-heat')).toHaveClass(/level-danger/)
  })

  test('a paused queue with nothing pending is not flagged', async ({ page }) => {
    await rewriteRpc(page, 'ListQueues', (m) => { patchQueue(m, 'emails', { isPaused: true, pending: '0', oldestPendingAt: undefined }) })
    await open(page)
    await expect(row(page, 'emails').locator('.badge-paused')).toBeVisible()
    await expect(row(page, 'emails').locator('.growing')).toHaveCount(0)
  })

  test('an active queue with the same backlog age is red too', async ({ page }) => {
    await rewriteRpc(page, 'ListQueues', (m) => { patchQueue(m, 'emails', { isPaused: false, oldestPendingAt: old() }) })
    await open(page)
    await expect(row(page, 'emails').locator('.age-heat')).toHaveClass(/level-danger/)
    await expect(row(page, 'emails').locator('.growing')).toHaveCount(0)
  })
})

test.describe('Queues: figures say what they are', () => {
  test('the failure rate shows its denominator beside the percentage, no hover needed', async ({ page }) => {
    await open(page)
    await expect(row(page, 'default').locator('td.rate')).toHaveText(/^\d+\.\d%\s*\d+ \/ \d+$/)
    await expect(row(page, 'default').locator('td.rate .fraction')).toBeVisible()
  })

  test('the oldest-pending cell states its amber and red thresholds in its title (the shared age rule)', async ({ page }) => {
    await open(page)
    await expect(row(page, 'default').locator('td:has(.age-heat) > span[title]')).toHaveAttribute('title', 'Pending for over 2 minutes is amber; over 10 minutes is red.')
  })

  test('the footer has Open work, and says "paused jobs" (a job state, distinct from "Queue paused")', async ({ page }) => {
    await open(page)
    const footer = page.locator('.totals-footer')
    await expect(footer).toContainText(/\d+ open work/)
    await expect(footer).toContainText(/\d+ paused jobs/)
    await expect(footer.locator('span[title^="Open work:"]')).toHaveCount(1)
  })
})

test.describe('Queues: the Mix key', () => {
  test('lists every status with its swatch, and names the failed pattern in words', async ({ page }) => {
    await open(page)
    // I6: the key sits in the Mix column header on a desktop (its summary reads "Key", right beside the word it explains).
    const key = page.locator('.queues-table thead th details.mix-key')
    await expect(key.locator('summary')).toHaveText('Key')
    await key.locator('summary').click()
    const items = await key.locator('li').evaluateAll((els) => els.map((e) => e.textContent!.replace(/\s+/g, ' ').trim()))
    expect(items).toEqual(['failed hatched', 'retrying', 'running', 'pending', 'waiting', 'paused', 'cancelled', 'completed'])
    await expect(key.locator('li .swatch')).toHaveCount(8)
  })
})

test.describe('Queues: actions', () => {
  test('nothing destructive is on the page at rest: no purge control exists and no button is red', async ({ page }) => {
    await open(page)
    await expect(page.locator('.btn-purge, .btn-purge-secondary, .btn-retry-failed')).toHaveCount(0)
    const danger = await token(page, '--sig-danger')
    for (const b of await page.locator('.queues-table tbody button').all()) {
      const style = await b.evaluate((e) => { const s = getComputedStyle(e); return [s.color, s.borderTopColor, s.backgroundColor] })
      expect(style).not.toContain(danger)
    }
  })

  test('the menu holds retry and the purges; red appears only inside it', async ({ page }) => {
    await open(page)
    const r = row(page, 'default')
    await trigger(r, 'default').click()
    const menu = page.getByRole('menu', { name: 'More actions for queue default' })
    await expect(menu.getByRole('menuitem')).toHaveText([/^Retry failed \(\d+\)$/, 'Purge failed', 'Purge completed'])
    const danger = await token(page, '--sig-danger')
    expect(await r.locator('.btn-purge').evaluate((e) => getComputedStyle(e).color)).toBe(danger)
    // I6: only Purge failed is danger; Purge completed removes finished, successful work and is drawn neutral.
    const neutral = await token(page, '--fg-primary')
    expect(await r.locator('.btn-purge-secondary').evaluate((e) => getComputedStyle(e).color)).toBe(neutral)
    expect(await r.locator('.btn-retry-failed').evaluate((e) => getComputedStyle(e).color)).toBe(neutral)
    expect(neutral).not.toBe(danger)
  })

  test('the menu is keyboard reachable: opens on Enter, arrows move, Escape closes and returns focus', async ({ page }) => {
    await open(page)
    const t = trigger(row(page, 'default'), 'default')
    await t.focus()
    await page.keyboard.press('Enter')
    const items = page.getByRole('menuitem')
    await expect(items.first()).toBeFocused()
    await page.keyboard.press('ArrowDown')
    await expect(items.nth(1)).toBeFocused()
    await page.keyboard.press('End')
    await expect(items.last()).toBeFocused()
    await page.keyboard.press('Home')
    await expect(items.first()).toBeFocused()
    await page.keyboard.press('Escape')
    await expect(page.getByRole('menu')).toHaveCount(0)
    await expect(t).toBeFocused()
    await expect(t).toHaveAttribute('aria-expanded', 'false')
  })

  test('a clean queue with no completed jobs has nothing to put in a menu, and no empty trigger', async ({ page }) => {
    await rewriteRpc(page, 'ListQueues', (m) => {
      patchQueue(m, 'emails', { failed: '0', completed: '0' })
    })
    await open(page)
    await expect(row(page, 'emails').locator('.overflow-trigger')).toHaveCount(0)
    await expect(row(page, 'emails').locator('.btn-pause-queue')).toBeVisible()
  })

  test('Retry failed names its scope, needs REQUEUE, sends nothing on cancel and exactly the read ids on confirm', async ({ page }) => {
    const sent: string[][] = []
    await page.route('**/jobs.v1.JobsService/BulkRetryJobs', async (route) => {
      sent.push(JSON.parse(route.request().postData() ?? '{}').ids)
      await route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ count: sent.at(-1)!.length }) })
    })
    const listed: string[] = []
    page.on('response', async (res) => {
      if (!res.url().endsWith('/ListJobs')) return
      const req = res.request().postDataJSON()
      if (req.status === 'failed' && req.queue === 'default') for (const j of (await res.json()).jobs ?? []) listed.push(j.id)
    })
    await open(page)
    const r = row(page, 'default')
    const failed = Number(await r.locator('[data-col="failed"]').innerText())
    expect(failed).toBeGreaterThan(0)
    await trigger(r, 'default').click()
    await r.locator('.btn-retry-failed').click()

    const dialog = page.getByRole('dialog')
    await expect(dialog).toBeVisible()
    await expect(dialog).toContainText(`${failed} failed jobs in "default"`)
    await expect(dialog).toContainText('saved checkpoints are cleared')
    await expect(dialog).toContainText('Read just now; jobs that fail after this are not included.')
    await expect(dialog.locator('.blast-radius')).toHaveCount(0)
    const go = dialog.locator('.confirm-go')
    await expect(go).toBeDisabled()
    await dialog.getByRole('textbox').fill('REQUEUE')
    await expect(go).toBeEnabled()
    await dialog.getByRole('button', { name: 'Cancel' }).click()
    await expect(dialog).toHaveCount(0)
    expect(sent).toHaveLength(0)

    await trigger(r, 'default').click()
    await r.locator('.btn-retry-failed').click()
    await dialog.getByRole('textbox').fill('REQUEUE')
    await dialog.locator('.confirm-go').click()
    await expect(page.locator('.toast-ok').filter({ hasText: `Retried ${failed} of ${failed} failed jobs on "default"` }).first()).toBeVisible()
    expect(sent).toHaveLength(1)
    expect([...sent[0]].sort()).toEqual([...new Set(listed)].sort())
    expect(sent[0]).toHaveLength(failed)
  })

  test('more than 1,000 failed jobs: the item is disabled and says why; nothing is read', async ({ page }) => {
    await rewriteRpc(page, 'ListQueues', (m) => { patchQueue(m, 'default', { failed: '1500' }) })
    const reads = countRpc(page, 'ListJobs', (r) => r.status === 'failed')
    await open(page)
    const r = row(page, 'default')
    await trigger(r, 'default').click()
    const item = r.locator('.btn-retry-failed')
    await expect(item).toBeDisabled()
    await expect(item).toHaveAttribute('title', /More than 1,000 failed jobs/)
    expect(reads.count).toBe(0)
  })

  test('a retry the server fails says some jobs may have been retried, and the list is re-read', async ({ page }) => {
    await page.route('**/jobs.v1.JobsService/BulkRetryJobs', (route) =>
      route.fulfill({ status: 503, contentType: 'application/json', body: JSON.stringify({ code: 'unavailable', message: 'db is down' }) }))
    await open(page)
    const r = row(page, 'default')
    await trigger(r, 'default').click()
    await r.locator('.btn-retry-failed').click()
    const dialog = page.getByRole('dialog')
    await dialog.getByRole('textbox').fill('REQUEUE')
    const reads = countRpc(page, 'ListQueues')
    await dialog.locator('.confirm-go').click()
    const toast = page.locator('.toast-err').first()
    await expect(toast).toContainText(/Retry on "default" failed: db is down\. Some of the \d+ jobs may have been retried; the list was refreshed\./)
    await expect(dialog).toHaveCount(0)
    await expect.poll(() => reads.count).toBeGreaterThanOrEqual(1)
  })

  test('purge keeps its typed-name confirm, and the button is neutral until it is armed', async ({ page }) => {
    await page.route('**/jobs.v1.JobsService/PurgeQueue', (route) => route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ deleted: '7' }) }))
    await open(page)
    const r = row(page, 'default')
    await trigger(r, 'default').click()
    await r.locator('.btn-purge').click()
    const dialog = page.getByRole('dialog')
    await expect(dialog.locator('.blast-radius')).toContainText('This permanently deletes')
    await expect(dialog).toContainText(/Up to \d+ failed jobs, dead-lettered ones included\. The count is as of the last refresh and can change before the purge runs\./)
    await expect(dialog.locator('.confirm-go')).toBeDisabled()
    await dialog.getByRole('textbox').fill('default')
    await expect(dialog.locator('.confirm-go')).toHaveClass(/solid/)
    await dialog.locator('.confirm-go').click()
    await expect(page.locator('.toast-ok').filter({ hasText: 'deleted 7 failed jobs' }).first()).toBeVisible()
  })

  test('Pause is one request even when clicked twice in one task', async ({ page }) => {
    let paused = 0
    await page.route('**/jobs.v1.JobsService/PauseQueue', async (route) => {
      paused++
      await new Promise((r) => setTimeout(r, 300))
      await route.fulfill({ status: 200, contentType: 'application/json', body: '{}' })
    })
    await open(page)
    const b = row(page, 'emails').locator('.btn-pause-queue')
    await b.evaluate((el: HTMLButtonElement) => { el.click(); el.click() })
    await expect(page.locator('.toast-ok').filter({ hasText: 'queue "emails" paused' }).first()).toBeVisible()
    expect(paused).toBe(1)
  })

  test('a failed pause says what failed, in words, with no RPC code', async ({ page }) => {
    await page.route('**/jobs.v1.JobsService/PauseQueue', (route) =>
      route.fulfill({ status: 503, contentType: 'application/json', body: JSON.stringify({ code: 'unavailable', message: 'db is down' }) }))
    await open(page)
    await row(page, 'emails').locator('.btn-pause-queue').click()
    const toast = page.locator('.toast-err').first()
    await expect(toast).toContainText(`Couldn't pause queue "emails": db is down`)
    await expect(toast).not.toContainText('[unavailable]')
  })
})

test.describe('Queues: URL, filter, sort', () => {
  test('a header click sorts, flips, and writes the URL; reload keeps it', async ({ page }) => {
    await open(page)
    const failedHeader = page.locator('.queues-table thead th', { has: page.getByRole('button', { name: 'Failed', exact: true }) })
    await failedHeader.getByRole('button').click()
    await expect(failedHeader).toHaveAttribute('aria-sort', 'descending')
    await expect(page).toHaveURL(/#\/queues\?sort=failed%3Adesc$/)
    await failedHeader.getByRole('button').click()
    await expect(failedHeader).toHaveAttribute('aria-sort', 'ascending')
    await expect(page.locator('.queues-table tbody tr').first()).toContainText('emails')
    await page.reload()
    await expect(page.locator('.queues-table thead th', { has: page.getByRole('button', { name: 'Failed', exact: true }) })).toHaveAttribute('aria-sort', 'ascending')
  })

  test('the filter is the URL, survives reload, and a filter with no match offers Clear', async ({ page }) => {
    await open(page, '/#/queues?q=ema')
    await expect(page.locator('.queues-table tbody tr')).toHaveCount(1)
    await expect(page.locator('.filters input')).toHaveValue('ema')
    await page.locator('.filters input').fill('nothing-here')
    await expect(page).toHaveURL(/#\/queues\?q=nothing-here$/)
    await expect(page.locator('.empty')).toContainText('No queues match "nothing-here"')
    await page.getByRole('button', { name: 'Clear filter' }).click()
    await expect(page).toHaveURL(/#\/queues$/)
    await expect(page.locator('.queues-table tbody tr')).toHaveCount(2)
  })

  test('typing in the filter keeps focus', async ({ page }) => {
    await open(page)
    await page.locator('.filters input').click()
    await page.keyboard.type('def', { delay: 30 })
    await expect(page.locator('.filters input')).toBeFocused()
    await expect(page.locator('.filters input')).toHaveValue('def')
  })
})

test.describe('Queues: states', () => {
  test('first load fails: one plain page with Reload and Details; the title says so', async ({ page }) => {
    const failing = await failRpc(page, 'ListQueues', 500, 'internal', 'boom')
    await page.goto(QUEUES)
    const state = page.locator('.page-state[data-kind="failed"]')
    await expect(state).toBeVisible({ timeout: 10_000 })
    await expect(state).toContainText('The server hit an error.')
    await expect(page.locator('.queues-table')).toHaveCount(0)
    await expect(page).toHaveTitle("Couldn't load queues · Durable Jobs")
    failing.stop()
    await state.getByRole('button', { name: 'Reload', exact: true }).click()
    await expect(page.locator('.queues-table')).toBeVisible()
    await expect(page).toHaveTitle('Queues · Durable Jobs')
  })

  test('a later failure keeps the rows and shows the stale strip with Reload, and no toast', async ({ page }) => {
    await noLiveStream(page)
    await open(page)
    const failing = await failRpc(page, 'ListQueues', 500, 'unavailable', 'blip')
    const stale = page.getByTestId('queues-stale')
    await expect(stale).toBeVisible({ timeout: 9000 })
    await expect(stale).toContainText('last good read')
    await expect(page.locator('.queues-table tbody tr')).toHaveCount(2)
    await expect(page.locator('.toast-err')).toHaveCount(0)
    failing.stop()
    await stale.getByRole('button', { name: 'Reload', exact: true }).click()
    await expect(stale).toHaveCount(0)
  })

  test('no queues at all is an empty state, not a table with nothing in it', async ({ page }) => {
    await rewriteRpc(page, 'ListQueues', (m) => { m.queues = [] })
    await page.goto(QUEUES)
    await expect(page.locator('.empty')).toContainText('No queues yet')
    await expect(page.locator('.totals-footer')).toHaveCount(0)
    // No filters, sort or key over nothing, and the icon is the queue's, not a magnifier.
    await expect(page.locator('.filters')).toHaveCount(0)
    await expect(page.locator('.mix-key')).toHaveCount(0)
    await expect(page.locator('.empty svg path')).toHaveAttribute('d', icons.queue)
  })

  test('frozen: the notice shows and the list stops refreshing until resumed', async ({ page }) => {
    await open(page)
    await expect(page.getByTestId('live-toggle')).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    await page.getByTestId('live-toggle').click()
    await expect(page.getByTestId('frozen-notice')).toBeVisible()
    const reads = countRpc(page, 'ListQueues')
    // A negative: frozen means no read over a window that would have held an event-driven refresh (settle is 2.2s after a
    // change, events arrive in well under 1.5s), so a duration is the only thing to wait for.
    await page.waitForTimeout(1500)
    expect(reads.count).toBe(0)
  })

  test('the totals footer is every queue, and says so, while a filter hides rows', async ({ page }) => {
    await open(page, '/#/queues?q=ema')
    await expect(page.locator('.totals-footer')).toContainText('All queues')
    await expect(page.locator('.summary')).toContainText('1 of 2 queues')
  })
})

test.describe('Queues at 375', () => {
  test.use({ viewport: { width: 375, height: 812 } })

  test('stacked cards, no sideways scroll, every control a 44px target', async ({ page }) => {
    await open(page)
    await expect(page.locator('.cards .card')).toHaveCount(2)
    await expect(page.locator('.queues-table')).toHaveCount(0)
    expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)).toBeLessThanOrEqual(0)
    for (const selector of ['.cards .btn', '.cards .overflow-trigger', '.cards .queue-link', '.cards a.count', '.filters input', '.filters select']) {
      for (const el of await page.locator(selector).all()) {
        const box = (await el.boundingBox())!
        expect(box.height, selector).toBeGreaterThanOrEqual(44)
      }
    }
    for (const el of await page.locator('.cards .overflow-trigger').all()) expect((await el.boundingBox())!.width).toBeGreaterThanOrEqual(44)
  })

  test('the card carries counts, rate, oldest pending, Mix and one primary action', async ({ page }) => {
    await open(page)
    const card = page.locator('.cards .card', { hasText: 'default' })
    await expect(card.locator('dt')).toHaveText(['Open work', 'Pending', 'Running', 'Paused jobs', 'Failed', 'Fail rate · lifetime', 'Oldest pending'])
    await expect(card.locator('.mix-bar')).toBeVisible()
    await expect(card.locator('.btn-pause-queue')).toHaveAccessibleName('Pause queue default')
    await expect(card.locator('.age-heat')).toContainText('ago')
  })

  test('sort is a named Select with the same options as the columns; it writes the URL', async ({ page }) => {
    await open(page)
    const sort = page.getByRole('combobox', { name: 'Sort queues' })
    await expect(sort).toHaveValue('attention:desc')
    await sort.selectOption('name:asc')
    await expect(page).toHaveURL(/#\/queues\?sort=name%3Aasc$/)
    await expect(page.locator('.cards .card').first()).toContainText('default')
    await sort.selectOption('failed:desc')
    await expect(page.locator('.cards .card').first()).toContainText('default')
    await sort.selectOption('attention:desc')
    await expect(page).toHaveURL(/#\/queues$/)
  })

  test('the Select can show ANY applied sort: a reversed column from a link or a header is selected, and named', async ({ page }) => {
    await open(page, '/#/queues?sort=failed%3Aasc')
    const sort = page.getByRole('combobox', { name: 'Sort queues' })
    await expect(sort).toHaveValue('failed:asc')
    await expect(sort.locator('option:checked')).toHaveText('Most failed, ascending')
    await expect(page.locator('.cards .card').first()).toContainText('emails')
  })

  test('the card menu opens within the screen and its items are 44px', async ({ page }) => {
    await open(page)
    await page.locator('.cards .card', { hasText: 'default' }).getByRole('button', { name: 'More actions for queue default' }).click()
    const menu = (await page.getByRole('menu').boundingBox())!
    expect(menu.x).toBeGreaterThanOrEqual(0)
    expect(menu.x + menu.width).toBeLessThanOrEqual(375)
    for (const item of await page.getByRole('menuitem').all()) expect((await item.boundingBox())!.height).toBeGreaterThanOrEqual(44)
  })
})
