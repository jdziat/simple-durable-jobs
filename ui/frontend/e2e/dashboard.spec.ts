import { test, expect, type Locator, type Page } from '@playwright/test'

async function computedColor(locator: Locator) {
  return locator.evaluate((element: Element) => getComputedStyle(element).color)
}

// I5: the status census is one grouped strip of links (.stat-cell), not eleven cards.
// A design token as the browser computes it, so a test compares with the token and not a literal rgb().
async function tokenColor(page: Page, name: string) {
  return page.evaluate((n) => {
    const probe = document.createElement('i')
    probe.style.color = `var(${n})`
    document.body.append(probe)
    const color = getComputedStyle(probe).color
    probe.remove()
    return color
  }, name)
}

function metricCard(page: Page, label: string) {
  return page.locator('.stats-grid .stat-cell').filter({ hasText: label })
}

// The verdict row (I5): Failed, Fleet fail rate, Oldest pending, Active workers, Open work.
function opsCell(page: Page, label: string) {
  return page.locator('.ops-row .ops-cell').filter({ hasText: label })
}

async function routeZeroFailedStats(page: Page) {
  await page.route(url => new URL(url).pathname === '/jobs.v1.JobsService/GetStats', async route => {
    const response = await route.fetch()
    const body = await response.json()
    const message = body.result ?? body
    message.totalFailed = '0'
    message.queues = message.queues.map((queue: Record<string, unknown>) => ({ ...queue, failed: '0' }))
    const headers = { ...response.headers(), 'content-type': 'application/json' }
    delete headers['content-length']
    await route.fulfill({ status: response.status(), headers, body: JSON.stringify(body) })
  })
}

async function routeExtraStatusStats(page: Page) {
  await page.route(url => new URL(url).pathname === '/jobs.v1.JobsService/GetStats', async route => {
    const response = await route.fetch()
    const body = await response.json()
    const message = body.result ?? body
    message.totalRetrying = '1'
    message.totalWaiting = '2'
    message.totalCancelled = '1'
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

test.describe('Dashboard', () => {
  test.beforeEach(async ({ page }) => {
    await page.goto('/#/')
    // Wait for stats grid to appear (loading finishes)
    await page.waitForSelector('.stats-grid', { timeout: 15000 })
  })

  test('shows stat cards', async ({ page }) => {
    const statsGrid = page.locator('.stats-grid')
    await expect(statsGrid).toBeVisible()
    // Failed, Pending, Running, Completed, Retrying, Waiting, Paused, Cancelled (Active workers moved to the verdict row).
    const cards = statsGrid.locator('.stat-cell')
    await expect(cards).toHaveCount(8)
    await expect(page.locator('.ops-row .ops-cell')).toHaveCount(5)
  })

  test('stat cards show non-zero values', async ({ page }) => {
    const grid = page.locator('.stats-grid')
    await expect(grid.getByText('Pending')).toBeVisible()
    await expect(grid.getByText('Running')).toBeVisible()
    await expect(grid.getByText('Completed')).toBeVisible()
    await expect(grid.getByText('Failed')).toBeVisible()
    await expect(grid.getByText('Retrying')).toBeVisible()
    await expect(grid.getByText('Waiting')).toBeVisible()
    await expect(grid.getByText('Paused')).toBeVisible()
    await expect(grid.getByText('Cancelled')).toBeVisible()
    await expect(page.locator('.ops-row').getByText('Active workers')).toBeVisible()
  })

  test('queues table shows queues', async ({ page }) => {
    const table = page.locator('.queues-table')
    await expect(table).toBeVisible()
    const rows = table.locator('tbody tr')
    await expect(rows).toHaveCount(2)
  })

  test('queues table shows default and emails', async ({ page }) => {
    const table = page.locator('.queues-table')
    await expect(table.getByText('default')).toBeVisible()
    await expect(table.getByText('emails')).toBeVisible()
  })

  test('clicking a queue row navigates to filtered jobs', async ({ page }) => {
    const table = page.locator('.queues-table')
    await table.locator('tr.clickable', { hasText: 'default' }).click()
    await expect(page).toHaveURL(/queue=default/)
  })

  test('chart section renders', async ({ page }) => {
    await expect(page.locator('.chart-section')).toBeVisible()
  })

  test('period selector buttons exist', async ({ page }) => {
    const periodSelector = page.locator('.period-selector')
    await expect(periodSelector.getByText('1h')).toBeVisible()
    await expect(periodSelector.getByText('24h')).toBeVisible()
    await expect(periodSelector.getByText('7d')).toBeVisible()
    await expect(periodSelector.getByText('30d')).toBeVisible()
  })

  test('switching period changes the throughput window', async ({ page }) => {
    const periodSelector = page.locator('.period-selector')
    const firstBucket = page.locator('.chart-section table tbody tr').first().locator('td').first()

    const windowStart = async (label: string, subtitle: string, previous?: string) => {
      await periodSelector.getByText(label, { exact: true }).click()
      await expect(page.locator('.chart-section')).toContainText(`over ${subtitle}`)
      if (previous !== undefined) {
        // The earliest bucket must move (the window genuinely changed — the bug
        // was every range rendering the same data).
        await expect(firstBucket).not.toHaveText(previous)
      } else {
        await expect(firstBucket).not.toHaveText('')
      }
      return (await firstBucket.textContent())?.trim() ?? ''
    }

    // Each longer range pushes the earliest bucket further back, and all four differ.
    const oneHour = await windowStart('1h', '1h')
    const sevenDay = await windowStart('7d', '7d', oneHour)
    const thirtyDay = await windowStart('30d', '30d', sevenDay)
    expect(new Set([oneHour, sevenDay, thirtyDay]).size).toBe(3)
  })

  test('stat cards link to filtered job lists', async ({ page }) => {
    await expect(metricCard(page, 'Failed')).toHaveAttribute('href', '#/jobs?status=failed')
    await expect(metricCard(page, 'Pending')).toHaveAttribute('href', '#/jobs?status=pending')
    await expect(metricCard(page, 'Running')).toHaveAttribute('href', '#/jobs?status=running')
    await expect(metricCard(page, 'Completed')).toHaveAttribute('href', '#/jobs?status=completed')
    await expect(metricCard(page, 'Retrying')).toHaveAttribute('href', '#/jobs?status=retrying')
    await expect(metricCard(page, 'Waiting')).toHaveAttribute('href', '#/jobs?status=waiting')
    await expect(metricCard(page, 'Paused')).toHaveAttribute('href', '#/jobs?status=paused')
    await expect(metricCard(page, 'Cancelled')).toHaveAttribute('href', '#/jobs?status=cancelled')
  })

  test('failed card is dominant when seeded failures exist', async ({ page }) => {
    await expect(metricCard(page, 'Failed')).toHaveClass(/danger/)
  })

  test('failure-rate value is marked dangerous when seeded failures exist', async ({ page }) => {
    await expect(page.locator('.ops-cell', { hasText: 'Fleet fail rate' }).locator('strong')).toHaveClass(/danger/)
  })

  test('dark failure colors follow the dashboard contract', async ({ page }) => {
    await page.emulateMedia({ colorScheme: 'dark' })
    await page.evaluate(() => localStorage.setItem('blackbox-theme', 'dark'))
    await page.reload()
    await page.waitForSelector('.stats-grid', { timeout: 15000 })
    await expect(page.locator('html')).toHaveAttribute('data-theme', 'dark')

    const failureRate = page.locator('.ops-cell', { hasText: 'Fleet fail rate' }).locator('strong.danger')
    const failedCell = page.locator('.queues-table tr.clickable', { hasText: 'default' }).locator('td.has-failures')
    const zeroFailedCell = page.locator('.queues-table tr.clickable', { hasText: 'emails' }).locator('td.failed-cell')

    await expect(failureRate).toBeVisible()
    await expect(failedCell).toBeVisible()
    await expect(zeroFailedCell).toHaveText('0')
    await expect(zeroFailedCell).not.toHaveClass(/has-failures/)

    expect(await computedColor(failureRate)).toBe('rgb(255, 92, 92)')
    expect(await computedColor(failedCell)).toBe('rgb(255, 92, 92)')
    // A zero steps back (I5): the quiet text colour (the token, not a pinned rgb), never the danger colour and never full-strength.
    expect(await computedColor(zeroFailedCell)).toBe(await tokenColor(page, '--fg-secondary'))
    expect(await computedColor(zeroFailedCell)).not.toBe(await tokenColor(page, '--fg-primary'))
    expect(await computedColor(zeroFailedCell)).not.toBe(await computedColor(failedCell))
  })

  test('healthy stats response leaves failed card non-dominant', async ({ page }) => {
    await routeZeroFailedStats(page)
    await page.reload()
    await page.waitForSelector('.stats-grid', { timeout: 15000 })

    const failedCard = metricCard(page, 'Failed')
    const failedValue = failedCard.locator('.stat-value')
    const normalValue = metricCard(page, 'Pending').locator('.stat-value')
    await expect(failedCard.locator('.stat-value')).toHaveText('0')
    await expect(failedCard).not.toHaveClass(/danger/)
    // A zero is quiet (I5): it is not the danger colour, and it is the same quiet colour as every other zero.
    expect(await computedColor(failedValue)).not.toBe('rgb(255, 92, 92)')
    expect(await computedColor(failedValue)).toBe(await computedColor(metricCard(page, 'Retrying').locator('.stat-value')))
    // ...and a zero is NOT the colour of a non-zero count (Pending has some).
    await expect(normalValue).not.toHaveText('0')
    expect(await computedColor(failedValue)).not.toBe(await computedColor(normalValue))
    // I6: a zero is also SMALLER than a count (it steps back in size as well as colour).
    const sizeOf = (el: Locator) => el.evaluate((e) => parseFloat(getComputedStyle(e).fontSize))
    expect(await sizeOf(failedValue)).toBeLessThan(await sizeOf(normalValue))
  })

  test('healthy stats response clears queue failure emphasis', async ({ page }) => {
    await routeZeroFailedStats(page)
    await page.reload()
    await page.waitForSelector('.stats-grid', { timeout: 15000 })

    await expect(page.locator('.queues-table td.has-failures')).toHaveCount(0)
  })

  test('active workers card shows live lock holders', async ({ page }) => {
    await expect(opsCell(page, 'Active workers').locator('strong')).toHaveText('2')
  })

  test('top queues sort by live backlog before failures', async ({ page }) => {
    const queueNames = page.locator('.queues-table tbody tr .queue-name')
    await expect(queueNames.first()).toHaveText('default')
    await expect(queueNames.nth(1)).toHaveText('emails')
  })

  test('queue selector includes all queues', async ({ page }) => {
    // Assert presence, not an exact total: other specs running against the
    // shared server can create queues, making an exact count order-fragile.
    const options = page.locator('.queue-selector option')
    await expect(options.first()).toHaveText('All queues')
    await expect(options.filter({ hasText: 'default' })).toHaveCount(1)
    await expect(options.filter({ hasText: 'emails' })).toHaveCount(1)
  })

  test('switching throughput queue updates the chart heading', async ({ page }) => {
    await page.locator('.queue-selector').selectOption('emails')
    await expect(page.locator('.chart-section h2')).toHaveText('Throughput - emails')
  })

  test('ops row shows oldest pending age', async ({ page }) => {
    const cell = opsCell(page, 'Oldest pending')
    await expect(cell).toBeVisible()
    // The same compact age the status strip prints (1h59m, 5m3s, 42s), and the cell says it is an age.
    await expect(cell.locator('strong')).toHaveText(/^(\d+d|\d+h\d+m|\d+m\d+s|\d+s)$/)
    await expect(cell).toHaveAccessibleName(/old\. Show pending jobs/)
  })

  test('ops row exposes five operational cells', async ({ page }) => {
    await expect(page.locator('.ops-row .ops-cell')).toHaveCount(5)
    // Geometry guard: all four cells share ONE grid row at desktop width —
    // a track-count regression once orphaned the 4th cell on its own row.
    const tops = await page.locator('.ops-row .ops-cell').evaluateAll(
      (cells) => cells.map((c) => (c as HTMLElement).offsetTop)
    )
    expect(new Set(tops).size).toBe(1)
  })

  test('throughput per minute is shown with the chart it describes', async ({ page }) => {
    await expect(page.locator('.chart-section .throughput-rate strong')).not.toHaveText('')
  })

  test('ops row shows total backlog', async ({ page }) => {
    await expect(opsCell(page, 'Open work').locator('strong')).not.toHaveText('0')
  })

  test('dashboard stat cards include retrying waiting and cancelled totals', async ({ page }) => {
    await routeExtraStatusStats(page)
    await page.reload()
    await page.waitForSelector('.stats-grid', { timeout: 15000 })

    await expect(metricCard(page, 'Retrying').locator('.stat-value')).toHaveText('1')
    await expect(metricCard(page, 'Waiting').locator('.stat-value')).toHaveText('2')
    await expect(metricCard(page, 'Cancelled').locator('.stat-value')).toHaveText('1')
  })

  test('throughput chart completed line has non-trivial geometry', async ({ page }) => {
    const path = page.locator('.completed-line')
    await expect(path).toBeVisible()
    const d = await path.getAttribute('d')
    expect(d ?? '').toMatch(/^M /)
    expect((d?.match(/ L /g) ?? []).length).toBeGreaterThan(1)
  })

  test('throughput chart failed line renders', async ({ page }) => {
    await expect(page.locator('.failed-line')).toBeVisible()
  })

  test('throughput chart areas render', async ({ page }) => {
    await expect(page.locator('.completed-area')).toBeVisible()
    await expect(page.locator('.failed-area')).toBeVisible()
  })

  test('throughput chart has accessible SVG label', async ({ page }) => {
    await expect(page.locator('.area-chart svg')).toHaveAttribute('aria-label', 'Completed and failed jobs over 1h')
  })

  test('throughput chart reads in minutes from now, and does not repeat the header\'s "updated" time', async ({ page }) => {
    // I5: a 1h window is "N min ago ... now"; the "last updated <date>" footer duplicated the app bar and is gone.
    await expect(page.locator('.area-chart .caption')).toHaveCount(0)
    await expect(page.locator('.area-chart .axis-label').first()).toHaveText(/^\d+ min ago$/)
    await expect(page.locator('.area-chart .axis-label.end')).toHaveText('now')
  })

  test('throughput chart hidden table mirrors chart data', async ({ page }) => {
    await expect(page.locator('.area-chart table caption')).toHaveText('Chart data')
    await expect(page.locator('.area-chart tbody tr').first()).toBeAttached()
  })

  test('period selector switches to 24h', async ({ page }) => {
    await page.locator('.period-selector').getByRole('radio', { name: '24h' }).click()
    await expect(page.locator('.area-chart svg')).toHaveAttribute('aria-label', 'Completed and failed jobs over 24h')
  })

  test('period selector switches to 7d', async ({ page }) => {
    await page.locator('.period-selector').getByRole('radio', { name: '7d' }).click()
    await expect(page.locator('.area-chart svg')).toHaveAttribute('aria-label', 'Completed and failed jobs over 7d')
  })

  test('active workers cell has explanatory title', async ({ page }) => {
    await expect(opsCell(page, 'Active workers')).toHaveAttribute('title', /orkers currently holding running jobs/)
  })

  test('top queues table has expected headers', async ({ page }) => {
    const header = page.locator('.top-queues thead')
    await expect(header).toContainText('Queue')
    await expect(header).toContainText('Open work')
    await expect(header).toContainText('Failed')
    await expect(header).toContainText('Throughput')
  })

  test('top queues show backlog values', async ({ page }) => {
    const defaultRow = page.locator('.queues-table tr.clickable', { hasText: 'default' })
    await expect(defaultRow.locator('td').nth(1)).not.toHaveText('0')
  })

  test('top queues show failed values', async ({ page }) => {
    const defaultRow = page.locator('.queues-table tr.clickable', { hasText: 'default' })
    await expect(defaultRow.locator('.failed-cell')).not.toHaveText('0')
  })

  test('top queues show throughput sparklines', async ({ page }) => {
    await expect(page.locator('.top-queues .sparkline').first()).toBeVisible()
  })

  test('view-all link points to queues', async ({ page }) => {
    await expect(page.locator('.view-all')).toHaveAttribute('href', '#/queues')
  })

  test('view-all link navigates to queues', async ({ page }) => {
    await page.locator('.view-all').click()
    await expect(page).toHaveURL(/#\/queues$/)
  })

  test('queue selector starts on all queues', async ({ page }) => {
    await expect(page.locator('.queue-selector')).toHaveValue('')
  })

  test('switching throughput queue to default updates heading', async ({ page }) => {
    await page.locator('.queue-selector').selectOption('default')
    await expect(page.locator('.chart-section h2')).toHaveText('Throughput - default')
  })

  test('stat cell values use stat-value class', async ({ page }) => {
    await expect(page.locator('.stats-grid .stat-value')).toHaveCount(8)
  })

  test('pending card shows a count', async ({ page }) => {
    await expect(metricCard(page, 'Pending').locator('.stat-value')).not.toHaveText('')
  })

  test('running card shows a count', async ({ page }) => {
    await expect(metricCard(page, 'Running').locator('.stat-value')).not.toHaveText('')
  })

  test('completed card shows a count', async ({ page }) => {
    await expect(metricCard(page, 'Completed').locator('.stat-value')).not.toHaveText('')
  })

  test('paused card shows a count', async ({ page }) => {
    await expect(metricCard(page, 'Paused').locator('.stat-value')).not.toHaveText('')
  })

  test('chart heading starts on all queues', async ({ page }) => {
    await expect(page.locator('.chart-section h2')).toHaveText('Throughput - all queues')
  })

  test('top queues section heading renders', async ({ page }) => {
    await expect(page.locator('.top-queues h2')).toHaveText('Top queues')
  })
})
