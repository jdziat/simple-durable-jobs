import { expect, test, type Page } from '@playwright/test'
import { icons } from '../src/lib/icons'
import { countRpc, failRpc, noLiveStream, rewriteRpc } from './helpers/rpc'
import { JOBS } from './helpers/seed-data'
import { pageBox, pager } from './helpers/pager'

// I5 Workflows list: failed first, a status filter that is the URL, honest segments, a way to the
// failed job. Read-only against the seed (one workflow, BatchProcess, root running, 1/3 done).

const WF = '/#/workflows'
const cards = (page: Page) => page.locator('.workflow-card')

async function open(page: Page, url = WF) {
  await page.goto(url)
  await expect(cards(page).first()).toBeVisible({ timeout: 10_000 })
}

/**
 * Three workflows: a healthy one, one with two failed children, one with a failed root.
 * The failing one carries the seeded root's id so GetWorkflow (Open failed job) finds a real tree to rewrite.
 */
async function mixed(page: Page) {
  await rewriteRpc(page, 'ListWorkflows', (m) => {
    const base = m.workflows[0]
    const made = (id: string, type: string, created: string, over: Record<string, unknown>, rootOver: Record<string, unknown> = {}) => ({
      ...base, ...over, rootJob: { ...base.rootJob, id, type, createdAt: created, ...rootOver },
    })
    m.workflows = [
      made('00000000-0000-4000-8000-000000000001', 'Healthy', '2026-12-05T12:00:00Z', { totalJobs: 4, completedJobs: 4, failedJobs: 0, runningJobs: 0 }, { status: 'completed' }),
      made(JOBS.WORKFLOW_ROOT, 'TwoFailed', '2026-12-05T10:00:00Z', { totalJobs: 6, completedJobs: 3, failedJobs: 2, runningJobs: 1 }),
      made('00000000-0000-4000-8000-000000000003', 'RootFailed', '2026-12-05T11:00:00Z', { totalJobs: 2, completedJobs: 2, failedJobs: 0, runningJobs: 0 }, { status: 'failed' }),
    ]
    m.total = '3'
  })
}

const types = (page: Page) => page.locator('.workflow-card .job-type').allTextContents()

test.describe('Workflows: filter and order', () => {
  test('the filter row is a named radio group of All, Failed, Running, Completed', async ({ page }) => {
    await open(page)
    const group = page.getByRole('radiogroup', { name: 'Filter workflows by root job status' })
    await expect(group.getByRole('radio')).toHaveText(['All', 'Failed', 'Running', 'Completed'])
    await expect(group.getByRole('radio', { name: 'All' })).toHaveAttribute('aria-checked', 'true')
  })

  test('choosing Failed asks the server for failed root jobs, writes the URL, and Back undoes it', async ({ page }) => {
    const asked: string[] = []
    page.on('request', (r) => {
      if (new URL(r.url()).pathname.endsWith('/ListWorkflows')) asked.push(r.postDataJSON().status ?? '')
    })
    await open(page)
    await page.getByRole('radio', { name: 'Failed' }).click()
    await expect(page).toHaveURL(/#\/workflows\?status=failed$/)
    await expect(page.getByRole('radio', { name: 'Failed' })).toHaveAttribute('aria-checked', 'true')
    await expect.poll(() => asked.at(-1)).toBe('failed')
    await expect(page.locator('.empty')).toContainText('No workflows match')
    await page.goBack()
    await expect(page).toHaveURL(/#\/workflows$/)
    await expect(page.getByRole('radio', { name: 'All' })).toHaveAttribute('aria-checked', 'true')
    await expect(cards(page).first()).toBeVisible()
    await expect.poll(() => asked.at(-1)).toBe('')
  })

  test('a link with a status filters on arrival, and a status the row does not have still shows as active', async ({ page }) => {
    await page.goto('/#/workflows?status=paused')
    await expect(page.getByRole('radio', { name: 'Paused' })).toHaveAttribute('aria-checked', 'true')
    await expect(page.getByRole('radio')).toHaveCount(5)
  })

  test('failed first is the default: failing workflows lead, whatever order the server sent', async ({ page }) => {
    await mixed(page)
    await open(page)
    expect(await types(page)).toEqual(['TwoFailed', 'RootFailed', 'Healthy'])
    await expect(page.getByRole('combobox', { name: 'Sort workflows' })).toHaveValue('failed')
  })

  test('sorting and searching reorder this page only: no new request, and both are in the URL', async ({ page }) => {
    await mixed(page)
    await open(page)
    const reads = countRpc(page, 'ListWorkflows')
    await page.getByRole('combobox', { name: 'Sort workflows' }).selectOption('newest')
    expect(await types(page)).toEqual(['Healthy', 'RootFailed', 'TwoFailed'])
    await expect(page).toHaveURL(/#\/workflows\?sort=newest$/)
    await page.getByRole('searchbox', { name: 'Search workflows' }).fill('two')
    await expect(cards(page)).toHaveCount(1)
    await expect(page).toHaveURL(/#\/workflows\?q=two&sort=newest$/)
    // A negative: search and sort are local, so no read follows them; 500ms covers a debounce (the search is 250ms).
    await page.waitForTimeout(500)
    expect(reads.count).toBe(0)
    await page.reload()
    await expect(page.getByRole('searchbox', { name: 'Search workflows' })).toHaveValue('two')
  })

  test('Clear filters appears only when something is set, and restores failed first', async ({ page }) => {
    await mixed(page)
    await open(page)
    await expect(page.getByRole('button', { name: 'Clear filters' })).toHaveCount(0)
    await page.getByRole('combobox', { name: 'Sort workflows' }).selectOption('progress')
    await page.getByRole('button', { name: 'Clear filters' }).click()
    await expect(page.getByRole('combobox', { name: 'Sort workflows' })).toHaveValue('failed')
    await expect(page).toHaveURL(/#\/workflows$/)
  })
})

test.describe('Workflows: the card', () => {
  test('segments are named in words, failed jobs lead, and nothing says "running" for the roll-up', async ({ page }) => {
    await mixed(page)
    await open(page)
    const card = page.locator('.workflow-card', { hasText: 'TwoFailed' })
    await expect(card.locator('.progress-text')).toContainText('3/6 completed')
    await expect(card.locator('.progress-text .failed-count')).toHaveText('2 failed')
    await expect(card.locator('.progress-text')).toContainText('1 in progress')
    await expect(card.locator('.progress-text')).not.toContainText('running')
    await expect(card.getByRole('progressbar')).toHaveAccessibleName('3/6 completed, 2 failed, 1 in progress')
  })

  test('a failed root is never a green bar: a red end-cap, the words, and the bar\'s name say the root failed', async ({ page }) => {
    await mixed(page)
    await open(page)
    const failed = page.locator('.workflow-card', { hasText: 'RootFailed' })
    await expect(failed.locator('.root-cap')).toBeVisible()
    await expect(failed.locator('.progress-text .root-failed')).toHaveText('Root failed after children completed')
    await expect(failed.getByRole('progressbar')).toHaveAccessibleName('2/2 completed, root failed after children completed')
    const cap = await failed.locator('.root-cap').evaluate((e) => getComputedStyle(e).backgroundImage)
    expect(cap).toContain('repeating-linear-gradient')
    await expect(page.locator('.workflow-card', { hasText: 'Healthy' }).locator('.root-cap')).toHaveCount(0)
    await expect(page.locator('.workflow-card', { hasText: 'TwoFailed' }).locator('.root-cap')).toHaveCount(0)
  })

  test('a failing workflow offers Open failed job; a healthy one does not', async ({ page }) => {
    await mixed(page)
    await open(page)
    await expect(page.getByRole('button', { name: /^Open failed job in/ })).toHaveCount(2)
    await expect(page.locator('.wf-item', { hasText: 'Healthy' }).getByRole('button')).toHaveCount(0)
  })

  test('Open failed job goes to the first failed child', async ({ page }) => {
    await mixed(page)
    await rewriteRpc(page, 'GetWorkflow', (m) => {
      m.children = [
        { id: '00000000-0000-4000-8000-0000000000aa', type: 'Step', status: 'completed' },
        { id: '00000000-0000-4000-8000-0000000000bb', type: 'Step', status: 'failed' },
      ]
    })
    await open(page)
    await page.getByRole('button', { name: /^Open failed job in TwoFailed/ }).click()
    await expect(page).toHaveURL(/#\/jobs\/00000000-0000-4000-8000-0000000000bb$/)
  })

  test('a failed lookup says so and stays on the list', async ({ page }) => {
    await mixed(page)
    await failRpc(page, 'GetWorkflow', 500, 'unavailable', 'blip')
    await open(page)
    await page.getByRole('button', { name: /^Open failed job in TwoFailed/ }).click()
    await expect(page.locator('.toast-err').first()).toContainText("Couldn't open the failed job: blip")
    await expect(page).toHaveURL(/#\/workflows$/)
  })

  test('the card is still a link to the workflow with the root id in its footer', async ({ page }) => {
    await open(page)
    const card = page.locator(`.workflow-card[href="#/workflows/${JOBS.WORKFLOW_ROOT}"]`)
    await expect(card).toBeVisible()
    await expect(card.locator('.root-id')).toHaveText(JOBS.WORKFLOW_ROOT.slice(0, 8))
    await card.click()
    await expect(page).toHaveURL(new RegExp(`#/workflows/${JOBS.WORKFLOW_ROOT}$`))
  })
})

test.describe('Workflows: paging and states', () => {
  test('one page has no pager; many pages do, and Next asks for page 2 and writes the URL', async ({ page }) => {
    await open(page)
    // One page: the top pager is absent and the bottom one is only the range, as before.
    await expect(pager(page, 'top')).toHaveCount(0)
    await expect(pager(page, 'bottom')).toContainText('Showing 1-1 of 1')
    await expect(pager(page, 'bottom').getByRole('button')).toHaveCount(0)

    await rewriteRpc(page, 'ListWorkflows', (m) => { m.total = '45' })
    const asked: number[] = []
    page.on('request', (r) => {
      if (new URL(r.url()).pathname.endsWith('/ListWorkflows')) asked.push(r.postDataJSON().page ?? 1)
    })
    await page.reload()
    await expect(pageBox(page, 'top')).toHaveValue('1')
    await expect(pager(page, 'top')).toContainText('of 3')
    await expect(pageBox(page, 'bottom')).toHaveValue('1')
    await expect(pager(page, 'bottom')).toContainText('of 3')
    await pager(page, 'bottom').getByRole('button', { name: 'Next', exact: true }).click()
    await expect(page).toHaveURL(/#\/workflows\?page=2$/)
    await expect(pageBox(page, 'top')).toHaveValue('2')
    await expect(pager(page, 'top')).toContainText('of 3')
    await expect(pageBox(page, 'bottom')).toHaveValue('2')
    expect(asked).toContain(2)
    await pager(page, 'bottom').getByRole('button', { name: 'Previous', exact: true }).click()
    await expect(page).toHaveURL(/#\/workflows$/)
    await page.unrouteAll({ behavior: 'ignoreErrors' })
  })

  test('empty: "No workflows yet" says what a workflow is; a filter that hides all says "match"', async ({ page }) => {
    await rewriteRpc(page, 'ListWorkflows', (m) => { m.workflows = []; m.total = '0' })
    await page.goto(WF)
    await expect(page.locator('.empty')).toContainText('No workflows yet')
    await expect(page.locator('.empty')).toContainText('fans out into child jobs')
    // Nothing has ever run and nothing is filtered: no tabs, no search, no "Showing 0-0 of 0", a workflow icon.
    await expect(page.locator('.filters')).toHaveCount(0)
    await expect(pager(page, 'top')).toHaveCount(0)
    await expect(pager(page, 'bottom')).toHaveCount(0)
    await expect(page.getByRole('radiogroup')).toHaveCount(0)
    await expect(page.locator('.empty svg path')).toHaveAttribute('d', icons.workflow)
    // A docs text link (like Scheduled's), not a button that pretends to create one.
    const docs = page.locator('.empty').getByRole('link', { name: 'Workflows docs' })
    await expect(docs).toHaveAttribute('href', 'https://jdziat.github.io/simple-durable-jobs/docs/api-reference/workflows/')
    await expect(docs).toHaveAttribute('rel', /noopener/)
    await expect(page.locator('.empty').getByRole('button')).toHaveCount(0)
    await page.goto('/#/workflows?status=failed')
    await expect(page.locator('.empty')).toContainText('No workflows match')
    await expect(page.locator('.empty').getByRole('link')).toHaveCount(0)
    // A filtered empty result keeps its tabs (the way back), and still says nothing about "0-0 of 0".
    await expect(page.getByRole('radiogroup')).toBeVisible()
    await expect(pager(page, 'top')).toHaveCount(0)
    await expect(pager(page, 'bottom')).toHaveCount(0)
  })

  test('first load fails: one plain page with Reload', async ({ page }) => {
    const failing = await failRpc(page, 'ListWorkflows', 500, 'internal', 'boom')
    await page.goto(WF)
    const state = page.locator('.page-state[data-kind="failed"]')
    await expect(state).toBeVisible({ timeout: 10_000 })
    await expect(state).toContainText('The server hit an error.')
    await expect(page).toHaveTitle("Couldn't load workflows · Durable Jobs")
    failing.stop()
    await state.getByRole('button', { name: 'Reload', exact: true }).click()
    await expect(cards(page).first()).toBeVisible()
  })

  test('a later failure keeps the cards and shows the stale strip', async ({ page }) => {
    await noLiveStream(page)
    await open(page)
    const failing = await failRpc(page, 'ListWorkflows', 500, 'unavailable', 'blip')
    const stale = page.getByTestId('workflows-stale')
    await expect(stale).toBeVisible({ timeout: 9000 })
    await expect(cards(page)).toHaveCount(1)
    failing.stop()
    await stale.getByRole('button', { name: 'Reload', exact: true }).click()
    await expect(stale).toHaveCount(0)
  })

  test('loading shows skeleton cards of the real height', async ({ page }) => {
    let release!: () => void
    const gate = new Promise<void>((r) => { release = r })
    await page.route('**/jobs.v1.JobsService/ListWorkflows', async (route) => { await gate; await route.continue() })
    await page.goto(WF)
    const sk = page.locator('.skeleton-card').first()
    await expect(sk).toBeVisible()
    const skeletonHeight = (await sk.boundingBox())!.height
    release()
    await expect(cards(page).first()).toBeVisible()
    expect(Math.abs((await page.locator('.wf-item').first().boundingBox())!.height - skeletonHeight)).toBeLessThanOrEqual(48)
    expect(skeletonHeight).toBeGreaterThanOrEqual(116)
  })

  test('frozen: the notice shows and the list is not re-read', async ({ page }) => {
    await open(page)
    await expect(page.getByTestId('live-toggle')).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    await page.getByTestId('live-toggle').click()
    await expect(page.getByTestId('frozen-notice')).toBeVisible()
    const reads = countRpc(page, 'ListWorkflows')
    // A negative: no read while frozen, over a window long enough for an event-driven refresh (see the Queues test).
    await page.waitForTimeout(1500)
    expect(reads.count).toBe(0)
  })
})

test.describe('Workflows at 375', () => {
  test.use({ viewport: { width: 375, height: 812 } })

  test('filters and the open-failed button are 44px, nothing scrolls sideways', async ({ page }) => {
    await mixed(page)
    await open(page)
    expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)).toBeLessThanOrEqual(0)
    for (const selector of ['.filters input', '.filters select', '.filters [role="radio"]', '.btn-open-failed']) {
      for (const el of await page.locator(selector).all()) expect((await el.boundingBox())!.height, selector).toBeGreaterThanOrEqual(44)
    }
  })

  test('the four filters sit on one row', async ({ page }) => {
    await open(page)
    const tops = await page.locator('.filters [role="radio"]').evaluateAll((els) => els.map((e) => e.getBoundingClientRect().top))
    expect(tops).toHaveLength(4)
    expect(new Set(tops).size).toBe(1)
  })
})
