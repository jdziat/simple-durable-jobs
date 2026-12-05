import { expect, test, type Page } from '@playwright/test'
import { failRpc, noLiveStream, rewriteRpc } from './helpers/rpc'

// I5 Dashboard: a verdict first, then what failed and what is late, then the census and the chart.
// Read-only against the shared seed (7 failed, an oldest pending job ~2h old, 2 active workers).
// Named so it sorts before queues.spec.ts, which purges the seeded failures.

const DASH = '/#/'

async function open(page: Page, url = DASH) {
  await page.goto(url)
  await expect(page.locator('.verdict')).toBeVisible({ timeout: 15_000 })
}

/** A healthy fleet: nothing failed, nothing pending, a worker alive. */
async function calmStats(page: Page) {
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
}

/** A design token as the browser computes it (so a test does not hard-code a theme's colour). */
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

const cell = (page: Page, id: string) => page.locator(`.ops-row [data-cell="${id}"]`)

test.describe('Verdict: one answer, built from the status strip', () => {
  test('a failing fleet says so, with the failed, rate and oldest-pending cells in danger', async ({ page }) => {
    await open(page)
    await expect(page.locator('.verdict')).toHaveAttribute('data-state', 'attention')
    await expect(page.locator('.verdict .state-word')).toHaveText('Needs attention')
    for (const id of ['failed', 'failure-rate', 'oldest-pending']) await expect(cell(page, id)).toHaveAttribute('data-tone', 'danger')
    await expect(cell(page, 'workers')).toHaveAttribute('data-tone', 'neutral')
    await expect(cell(page, 'backlog')).toHaveAttribute('data-tone', 'neutral')
    expect(await cell(page, 'failed').locator('strong').evaluate((e) => getComputedStyle(e).color)).toBe(await token(page, '--sig-danger'))
  })

  test('every cell agrees with the shell status strip chip for the same fact', async ({ page }) => {
    await open(page)
    const strip = page.getByTestId('shell-status')
    await expect(strip).toHaveAttribute('data-state', 'attention')
    const tones: Record<string, string> = { failed: 'failed', 'failure-rate': 'failure-rate', 'oldest-pending': 'oldest-pending' }
    for (const [cellId, chipId] of Object.entries(tones)) {
      const chip = strip.locator(`[data-chip="${chipId}"]`)
      await expect(chip).toBeVisible()
      await expect(chip).toHaveClass(/danger/)
      await expect(cell(page, cellId)).toHaveAttribute('data-tone', 'danger')
    }
  })

  test('the oldest-pending thresholds are the strip\'s: amber at 2 minutes, red at 10', async ({ page }) => {
    // [age, tone, chips in the strip at that tone]: a neutral age has no chip at all.
    for (const [ageMs, tone, chips] of [[60_000, 'neutral', 0], [150_000, 'warn', 1], [700_000, 'danger', 1]] as const) {
      // Routes stack and the newest answers first, so each round's rewrite replaces the last.
      await rewriteRpc(page, 'GetStats', (m) => {
        const at = new Date(Date.now() - ageMs).toISOString()
        m.oldestPendingAt = at
        m.queues = m.queues.map((q: any, i: number) => ({ ...q, oldestPendingAt: i === 0 ? at : undefined, isPaused: false }))
      })
      await page.goto(DASH)
      // A hash-only goto is not a reload: reload so the stats are fetched through this round's rewrite.
      await page.reload()
      await expect(cell(page, 'oldest-pending')).toHaveAttribute('data-tone', tone)
      await expect(page.getByTestId('shell-status').locator(`[data-chip="oldest-pending"].${tone}`)).toHaveCount(chips)
      await expect(page.getByTestId('shell-status').locator('[data-chip="oldest-pending"]')).toHaveCount(chips)
    }
  })

  test('calm: All clear in the verdict and the strip, nothing coloured, and an honest empty failure list', async ({ page }) => {
    await calmStats(page)
    await rewriteRpc(page, 'ListJobs', (m) => { m.jobs = []; m.total = '0' }, (r) => r.status === 'failed')
    await open(page)
    await expect(page.locator('.verdict')).toHaveAttribute('data-state', 'calm')
    await expect(page.locator('.verdict .state-word')).toHaveText('All clear')
    await expect(page.getByTestId('shell-status')).toHaveAttribute('data-state', 'calm')
    for (const id of ['failed', 'failure-rate', 'oldest-pending', 'workers', 'backlog']) await expect(cell(page, id)).toHaveAttribute('data-tone', 'neutral')
    await expect(page.locator('.recent-failures')).toContainText('No failures')
    await expect(cell(page, 'oldest-pending')).toHaveAttribute('title', 'Nothing is waiting to be claimed.')
    await expect(cell(page, 'oldest-pending').locator('strong')).toHaveText('—')
  })

  test('zeros step back: a zero is quieter than a count, in the verdict and in the census', async ({ page }) => {
    await calmStats(page)
    await open(page)
    const quiet = await cell(page, 'failed').locator('strong').evaluate((e) => getComputedStyle(e).color)
    const loud = await cell(page, 'workers').locator('strong').evaluate((e) => getComputedStyle(e).color)
    expect(quiet).not.toBe(loud)
    await expect(cell(page, 'failed')).toHaveClass(/quiet/)
    await expect(cell(page, 'workers')).not.toHaveClass(/quiet/)
    await expect(page.locator('.stat-cell.quiet')).toHaveCount(7)
  })

  test('every verdict cell is a link with an accessible name that carries the number', async ({ page }) => {
    await open(page)
    await expect(cell(page, 'failed')).toHaveAttribute('href', '#/jobs?status=failed')
    await expect(cell(page, 'failed')).toHaveAccessibleName(/^\d+ failed\. Show failed jobs$/)
    await expect(cell(page, 'failure-rate')).toHaveAccessibleName(/^[\d.]+% failure rate/)
    // The visible label says whose rate it is and over what window, so no hover is needed to read it.
    await expect(cell(page, 'failure-rate').locator('.ops-label')).toHaveText('Fleet fail rate · lifetime')
    await expect(page.getByTestId('shell-status').locator('[data-chip="failure-rate"] .chip-long')).toHaveText(/^[\d.]+% lifetime fail rate$/)
    await expect(cell(page, 'workers')).toHaveAccessibleName(/^\d+ active workers/)
    await expect(cell(page, 'backlog')).toHaveAccessibleName(/open work/)
    await cell(page, 'failed').click()
    await expect(page).toHaveURL(/#\/jobs\?status=failed/)
  })

  test('stale: a failing stats poll dims the last-known figures, says so, and is never All clear', async ({ page }) => {
    await noLiveStream(page)
    await open(page)
    await failRpc(page, 'GetStats', 500, 'unavailable', 'blip')
    await expect(page.locator('.verdict')).toHaveAttribute('data-state', 'stale', { timeout: 9000 })
    await expect(page.locator('.verdict .state-word')).toHaveText('Data is stale')
    await expect(page.locator('.verdict')).not.toContainText('All clear')
    await expect(page.locator('.verdict .since')).toContainText('last update')
    await expect(cell(page, 'failed')).toHaveAccessibleName(/stale/)
    await expect(cell(page, 'failed')).toHaveClass(/stale/)
    await expect(page.locator('.verdict').getByRole('button', { name: 'Reload', exact: true })).toBeVisible()
  })

  test('a stats call that fails on the first load is one plain page with Reload, not a half-drawn dashboard', async ({ page }) => {
    const failing = await failRpc(page, 'GetStats', 500, 'internal', 'boom')
    await page.goto(DASH)
    const state = page.locator('.page-state[data-kind="failed"]')
    await expect(state).toBeVisible({ timeout: 10_000 })
    await expect(state).toContainText('The server hit an error.')
    await expect(page.locator('.verdict')).toHaveCount(0)
    await expect(page.locator('.stats-grid')).toHaveCount(0)
    await expect(page).toHaveTitle("Couldn't load the dashboard · Durable Jobs")
    await expect(state.getByRole('button', { name: 'Reload', exact: true })).toBeVisible()
    await state.locator('summary').click()
    await expect(state.locator('pre')).toContainText('boom')
    failing.stop()
    await state.getByRole('button', { name: 'Reload', exact: true }).click()
    await expect(page.locator('.verdict')).toBeVisible()
    await expect(page).toHaveTitle('Dashboard · Durable Jobs')
  })
})

test.describe('Recent failures and oldest pending', () => {
  test('lists five failures, each a link to its job, with the first line of the error, in the SERVER\'s order (newest failure first)', async ({ page }) => {
    let served: string[] = []
    await page.route('**/jobs.v1.JobsService/ListJobs', async (route) => {
      const req = route.request().postDataJSON()
      const res = await route.fetch()
      if (req.status === 'failed' && req.limit === 5) served = ((await res.json()).jobs ?? []).map((j: { id: string }) => j.id)
      await route.fulfill({ response: res })
    })
    await open(page)
    const links = page.locator('.recent-failures a.failure-link')
    await expect(links).toHaveCount(5)
    for (const link of await links.all()) {
      await expect(link).toHaveAttribute('href', /^#\/jobs\/[0-9a-f-]{36}$/)
      await expect(link.locator('.f-type')).not.toHaveText('')
      await expect(link.locator('.f-reason')).not.toHaveText('')
    }
    expect(served).toHaveLength(5)
    const hrefs = await links.evaluateAll((els) => els.map((e) => e.getAttribute('href')))
    expect(hrefs).toEqual(served.map((id) => `#/jobs/${id}`))
    await expect(page.locator('.recent-failures .panel-link')).toHaveAttribute('href', '#/jobs?status=failed')
    await expect(page.locator('.recent-failures .panel-link')).toHaveText(/^View all \d+$/)
  })

  test('it asks the server for the thing it describes: failed jobs by when they failed, newest first, five of them', async ({ page }) => {
    const seen: Record<string, unknown>[] = []
    page.on('request', (r) => {
      if (new URL(r.url()).pathname.endsWith('/ListJobs')) seen.push(r.postDataJSON())
    })
    await open(page)
    await expect.poll(() => seen.some((r) => r.status === 'failed')).toBe(true)
    expect(seen.find((r) => r.status === 'failed')).toMatchObject({ status: 'failed', sortKey: 'completed_at', sortDir: 'desc', limit: 5 })
  })

  test('an old job that has just failed is listed first, whatever its creation time', async ({ page }) => {
    await rewriteRpc(page, 'ListJobs', (m) => {
      // The server (completed_at desc) put a job created long ago first; the page must not re-sort it away.
      const old = { ...m.jobs[0], id: '00000000-0000-4000-8000-0000000000aa', type: 'OldButJustFailed', createdAt: '2020-01-01T00:00:00Z', completedAt: new Date().toISOString(), lastError: 'just now' }
      m.jobs = [old, ...m.jobs.slice(0, 4)]
    }, (r) => r.status === 'failed')
    await open(page)
    await expect(page.locator('.recent-failures a.failure-link').first().locator('.f-type')).toHaveText('OldButJustFailed')
  })

  test('a dead-lettered failure is badged, and a failure opens its job', async ({ page }) => {
    await open(page)
    await expect(page.locator('.recent-failures .status-dead-lettered').first()).toBeVisible()
    await page.locator('.recent-failures a.failure-link').first().click()
    await expect(page).toHaveURL(/#\/jobs\/[0-9a-f-]{36}$/)
    await expect(page.getByRole('heading', { level: 1 })).not.toHaveText('Dashboard')
  })

  test('a failed ListJobs says so with Reload, never "No failures"', async ({ page }) => {
    const failing = await failRpc(page, 'ListJobs', 500, 'internal', 'boom', (r) => r.status === 'failed')
    await open(page)
    const panel = page.locator('.recent-failures')
    await expect(panel.locator('[role="alert"]')).toContainText('Recent failures could not be loaded.', { timeout: 10_000 })
    await expect(panel).not.toContainText('No failures')
    failing.stop()
    await panel.getByRole('button', { name: 'Reload', exact: true }).click()
    await expect(panel.locator('a.failure-link')).toHaveCount(5)
  })

  test('oldest pending is the verdict row\'s own cell: it opens the queue\'s pending list, never one job, and there is no second panel repeating it', async ({ page }) => {
    const pendingLookups: unknown[] = []
    page.on('request', (r) => {
      if (new URL(r.url()).pathname.endsWith('/ListJobs') && r.postDataJSON().status === 'pending') pendingLookups.push(r.postDataJSON())
    })
    await open(page)
    const oldest = cell(page, 'oldest-pending')
    await expect(oldest).toHaveAttribute('href', '#/jobs?status=pending&queue=default')
    await expect(oldest).toHaveAttribute('data-tone', 'danger')
    await expect(page.getByRole('heading', { name: 'Oldest pending', level: 2 })).toHaveCount(0)
    // A negative: nothing may be asked. 800ms is longer than the page's own first-load requests, which are already
    // settled (the verdict is visible); there is no event to wait for when the correct behaviour is to do nothing.
    await page.waitForTimeout(800)
    expect(pendingLookups).toHaveLength(0)
    await oldest.click()
    await expect(page).toHaveURL(/#\/jobs\?status=pending&queue=default$/)
  })

  test('a future-scheduled job older by creation cannot be named beside the age: even when ListJobs would return one', async ({ page }) => {
    await rewriteRpc(page, 'ListJobs', (m) => {
      m.jobs = [{ ...m.jobs[0], id: '00000000-0000-4000-8000-0000000000bb', type: 'ScheduledForNextWeek', status: 'pending', createdAt: '2019-01-01T00:00:00Z', runAt: new Date(Date.now() + 7 * 86400_000).toISOString() }]
    }, (r) => r.status === 'pending')
    await open(page)
    await expect(page.locator('.verdict')).not.toContainText('ScheduledForNextWeek')
    await expect(page.locator('a[href*="0000000000bb"]')).toHaveCount(0)
  })
})

test.describe('Status census', () => {
  test('four named groups hold every status; each cell links to the filtered Jobs list', async ({ page }) => {
    await open(page)
    const groups = page.locator('.stats-grid [role="group"]')
    await expect(groups).toHaveCount(4)
    const expected: [string, string[]][] = [
      ['Attention', ['failed', 'retrying']],
      ['In flight', ['running', 'pending', 'waiting']],
      ['Parked', ['paused', 'cancelled']],
      ['Done', ['completed']],
    ]
    for (const [name, statuses] of expected) {
      const group = page.getByRole('group', { name, exact: true })
      await expect(group.locator('.stat-cell')).toHaveCount(statuses.length)
      for (const status of statuses) await expect(group.locator(`a[href="#/jobs?status=${status}"]`)).toHaveCount(1)
    }
  })

  test('there is no dead-lettered or scheduled cell: the stats have no such counter', async ({ page }) => {
    await open(page)
    await expect(page.locator('.stats-grid')).not.toContainText(/dead-lettered|scheduled/i)
  })

  test('only a failed count carries danger', async ({ page }) => {
    await open(page)
    await expect(page.locator('.stats-grid .stat-cell.danger')).toHaveCount(1)
    await expect(metric(page, 'Failed')).toHaveClass(/danger/)
  })
})

function metric(page: Page, label: string) {
  return page.locator('.stats-grid .stat-cell').filter({ hasText: label })
}

test.describe('Throughput and period', () => {
  test('the period control is a named radio group and keeps its four periods', async ({ page }) => {
    await open(page)
    const group = page.getByRole('radiogroup', { name: 'Throughput period' })
    await expect(group.getByRole('radio')).toHaveText(['1h', '24h', '7d', '30d'])
    await expect(group.getByRole('radio', { name: '1h' })).toHaveAttribute('aria-checked', 'true')
  })
})

test.describe('Frozen', () => {
  test('freezing live updates shows the notice in the header slot and moves nothing', async ({ page }) => {
    await open(page)
    await expect(page.getByTestId('live-toggle')).toHaveAttribute('data-mode', 'live', { timeout: 10_000 })
    const before = await page.locator('.verdict').boundingBox()
    await page.getByTestId('live-toggle').click()
    await expect(page.getByTestId('frozen-notice')).toBeVisible()
    const after = await page.locator('.verdict').boundingBox()
    expect(after!.y).toBe(before!.y)
    // The verdict reads the same stats as the status bar, which keeps updating while lists are frozen.
    await expect(page.locator('.verdict')).toHaveAttribute('data-state', 'attention')
  })
})

test.describe('Dashboard at 375', () => {
  test.use({ viewport: { width: 375, height: 812 } })

  test('the verdict comes first and the KPIs end well above 700px', async ({ page }) => {
    await open(page)
    const verdict = (await page.locator('.verdict').boundingBox())!
    const opsEnd = await page.locator('.ops-row').evaluate((e) => e.getBoundingClientRect().bottom + window.scrollY)
    expect(verdict.y).toBeLessThan(220)
    expect(opsEnd).toBeLessThanOrEqual(700)
    // Nothing the reader needs sits above it: the failures list and census come after.
    const failuresTop = await page.locator('.recent-failures').evaluate((e) => e.getBoundingClientRect().top + window.scrollY)
    expect(failuresTop).toBeGreaterThan(opsEnd)
  })

  test('the five figures are two across, the odd one takes a full row', async ({ page }) => {
    await open(page)
    const boxes = await page.locator('.ops-row .ops-cell').evaluateAll((els) => els.map((e) => e.getBoundingClientRect()))
    expect(boxes).toHaveLength(5)
    expect(boxes[0].top).toBe(boxes[1].top)
    expect(boxes[0].left).toBeLessThan(boxes[1].left)
    expect(boxes[2].top).toBe(boxes[3].top)
    expect(boxes[4].width).toBeGreaterThan(boxes[0].width * 1.8)
  })

  test('targets are 44px and the page does not scroll sideways', async ({ page }) => {
    await open(page)
    for (const selector of ['.ops-cell', '.stat-cell', '.failure-link', '.recent-failures .panel-link', '.queue-selector', '.period-selector button']) {
      for (const el of await page.locator(selector).all()) {
        const box = (await el.boundingBox())!
        expect(box.height, selector).toBeGreaterThanOrEqual(44)
      }
    }
    expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)).toBeLessThanOrEqual(0)
  })

  test('the status census is two across, with the three in-flight statuses on one row', async ({ page }) => {
    await open(page)
    const flight = await page.locator('.stats-grid [data-group="flight"] .stat-cell').evaluateAll((els) => els.map((e) => e.getBoundingClientRect().top))
    expect(new Set(flight).size).toBe(1)
    const attention = await page.locator('.stats-grid [data-group="attention"] .stat-cell').evaluateAll((els) => els.map((e) => e.getBoundingClientRect().top))
    expect(new Set(attention).size).toBe(1)
  })

  test('the top-queues table fits: no sideways scroll, the trend column is dropped', async ({ page }) => {
    await open(page)
    await expect(page.locator('.top-queues th.spark-col')).toBeHidden()
    const overflow = await page.locator('.top-queues .table-wrap').evaluate((e) => e.scrollWidth - e.clientWidth)
    expect(overflow).toBeLessThanOrEqual(0)
  })

  test('loading reserves the same boxes: the verdict does not move when data lands', async ({ page }) => {
    let release!: () => void
    const gate = new Promise<void>((r) => { release = r })
    await page.route('**/jobs.v1.JobsService/GetStats', async (route) => { await gate; await route.continue() })
    await page.goto(DASH)
    await expect(page.getByRole('status', { name: 'Loading dashboard' })).toBeVisible()
    // Measured from the page title: the shell's own status chips appear when the stats land, and are not this page.
    const fromTitle = (selector: string) => page.evaluate((sel) => document.querySelector(sel)!.getBoundingClientRect().top - document.querySelector('h1')!.getBoundingClientRect().bottom, selector)
    const skeleton = await fromTitle('.sk-ops')
    release()
    await expect(page.locator('.verdict')).toBeVisible()
    expect(Math.abs((await fromTitle('.ops-row')) - skeleton)).toBeLessThanOrEqual(2)
  })
})

// ---- gate round: trust and state defects ----------------------------------------------------------------

async function inside(page: Page, selector: string, parent: string) {
  return page.evaluate(([sel, par]) => {
    const p = document.querySelector(par)!.getBoundingClientRect()
    return Array.from(document.querySelectorAll(sel)).every((el) => {
      const b = el.getBoundingClientRect()
      return b.left >= p.left - 1 && b.right <= p.right + 1 && b.top >= p.top - 1 && b.bottom <= p.bottom + 1
    })
  }, [selector, parent])
}

for (const [label, size] of [['1280', { width: 1280, height: 800 }], ['375', { width: 375, height: 812 }]] as const) {
  test.describe(`Stale header at ${label}`, () => {
    test.use({ viewport: size })

    test('stale is ONE compact chip in the header, nothing is clipped, and the page banner carries the sentence', async ({ page }) => {
      await noLiveStream(page)
      await open(page)
      await failRpc(page, 'GetStats', 500, 'unavailable', 'blip')
      const chip = page.getByTestId('shell-stale')
      await expect(chip).toBeVisible({ timeout: 9000 })
      await expect(chip).toHaveText(/^\s*Stale \d+s\s*$/)
      await expect(chip).toHaveAccessibleName(/^Data stale, last update \d+s ago$/)
      // The sentence is the page's, once.
      await expect(page.locator('.verdict .since')).toContainText('last update')
      await expect(page.locator('.ticker')).not.toContainText('last update')
      await expect(page.locator('.ticker')).not.toContainText('Data stale')
      // Nothing in the app bar is clipped or lies outside it.
      expect(await inside(page, '.ticker-left > *, .shell-status, .shell-status > *, .ticker-right > *', '.ticker')).toBe(true)
      const clipped = await page.evaluate(() => Array.from(document.querySelectorAll('.shell-status *, .ticker-left *')).filter((e) => e.clientWidth > 1 && e.scrollWidth > e.clientWidth + 1 && getComputedStyle(e).overflow !== 'visible').map((e) => `${e.tagName}.${e.getAttribute('class')} ${e.textContent}`))
      expect(clipped).toEqual([])
    })
  })
}

test.describe('Stale header at 1280: the status group has its own room', () => {
  test('it does not run under the heartbeat on its left or the controls on its right', async ({ page }) => {
    await page.setViewportSize({ width: 1280, height: 800 })
    await noLiveStream(page)
    await open(page)
    await failRpc(page, 'GetStats', 500, 'unavailable', 'blip')
    await expect(page.getByTestId('shell-stale')).toBeVisible({ timeout: 9000 })
    const [left, strip, right] = await page.evaluate(() => ['.ticker-left', '.shell-status', '.ticker-right'].map((s) => { const b = document.querySelector(s)!.getBoundingClientRect(); return [b.left, b.right] }))
    expect(strip[0]).toBeGreaterThanOrEqual(left[1] - 1)
    expect(strip[1]).toBeLessThanOrEqual(right[0] + 1)
    // ONE freshness cue: the chip says how long, the heartbeat text steps aside (it used to read "updated 9s ago" beside "Stale 8s").
    // Short timeouts on purpose: both must have flipped in the render that showed the chip. (With the retry window of the
    // default 5s, an age-only heartbeat would catch up at 15s and this would pass or fail with the timing: the blocker.)
    // I6: the text is ONE short word, never blank: a red dot with no words asks the reader to guess.
    await expect(page.locator('.heartbeat-text')).toHaveText('stale', { timeout: 750 })
    await expect(page.locator('.heartbeat')).toHaveClass(/stale/, { timeout: 750 })
  })
})

test.describe('Loading placeholders are visible', () => {
  for (const theme of ['dark', 'light']) test(`every skeleton block is at least 1.5:1 against the page it sits on (${theme})`, async ({ page }) => {
    await page.addInitScript((t) => { try { localStorage.setItem('blackbox-theme', t) } catch { /* storage blocked */ } }, theme)
    let release!: () => void
    const gate = new Promise<void>((r) => { release = r })
    await page.route('**/jobs.v1.JobsService/GetStats', async (route) => { await gate; await route.continue() })
    await page.goto(DASH)
    await expect(page.locator('.sk-cell').first()).toBeVisible()
    await expect(page.locator('html')).toHaveAttribute('data-theme', theme)
    const ratios = await page.evaluate(() => {
      const lum = (rgb: string) => {
        const [r, g, b] = (rgb.match(/[\d.]+/g) ?? ['0', '0', '0']).slice(0, 3).map((v) => { const c = Number(v) / 255; return c <= 0.03928 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4 })
        return 0.2126 * r + 0.7152 * g + 0.0722 * b
      }
      const page = getComputedStyle(document.body).backgroundColor
      return Array.from(document.querySelectorAll('.sk-headline, .sk-cell, .sk-triage, .chart-skeleton')).map((el) => {
        const a = lum(getComputedStyle(el).backgroundColor)
        const b = lum(page)
        return (Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05)
      })
    })
    expect(ratios.length).toBeGreaterThanOrEqual(8)
    for (const ratio of ratios) expect(ratio).toBeGreaterThanOrEqual(1.5)
    release()
  })
})

test.describe('Loading is neutral', () => {
  for (const [label, size, cue, cueText] of [['1280', { width: 1280, height: 800 }, '.heartbeat-text', 'connecting'], ['375', { width: 375, height: 812 }, '.heartbeat-age', '…']] as const) {
    test(`while the first answer is pending the app bar says Connecting, with no red and no stale cue, at ${label}`, async ({ page }) => {
      await page.setViewportSize(size)
      let release!: () => void
      const gate = new Promise<void>((r) => { release = r })
      await page.route('**/jobs.v1.JobsService/GetStats', async (route) => { await gate; await route.continue() })
      await page.goto(DASH)
      await expect(page.getByRole('status', { name: 'Loading dashboard' })).toBeVisible()
      // I6: "Connecting" is the STATS answer, said by the heartbeat; the toggle names the event stream only.
      await expect(page.getByTestId('live-toggle')).not.toContainText('Connecting')
      await expect(page.locator('.heartbeat')).not.toHaveClass(/stale/)
      await expect(page.locator('.heartbeat')).not.toHaveClass(/degraded/)
      const color = await page.locator('.heartbeat').evaluate((e) => getComputedStyle(e).color)
      expect(color).not.toBe(await token(page, '--sig-danger'))
      await expect(page.locator(cue)).toHaveText(cueText)
      // The skeleton has the verdict row's shape: a headline and five figure boxes.
      await expect(page.locator('.sk-cell')).toHaveCount(5)
      release()
      await expect(page.locator('.verdict')).toBeVisible()
    })
  }

  test('a first load that FAILED is not "connecting": it says there is no data', async ({ page }) => {
    await failRpc(page, 'GetStats', 500, 'internal', 'boom')
    await page.goto(DASH)
    await expect(page.locator('.heartbeat-text')).toHaveText('no data yet', { timeout: 10_000 })
    await expect(page.getByTestId('live-toggle')).not.toContainText('Connecting')
  })
})

test.describe('Layout: no dead band, no trailing void, a full-height rail', () => {
  for (const [label, size, maxGap] of [['1280', { width: 1280, height: 800 }, 40], ['375', { width: 375, height: 812 }, 28]] as const) {
    test(`the title starts right under the app bar at ${label}`, async ({ page }) => {
      await page.setViewportSize(size)
      await open(page)
      const gap = await page.evaluate(() => document.querySelector('h1')!.getBoundingClientRect().top - document.querySelector('.ticker')!.getBoundingClientRect().bottom)
      expect(gap).toBeLessThanOrEqual(maxGap)
      expect(gap).toBeGreaterThanOrEqual(0)
    })

    test(`the page ends with its content, not a void, at ${label}`, async ({ page }) => {
      await page.setViewportSize(size)
      await open(page)
      await expect(page.locator('.top-queues tbody tr').first()).toBeVisible()
      const void_ = await page.evaluate(() => {
        const last = document.querySelector('.top-queues')!.getBoundingClientRect().bottom + window.scrollY
        return document.documentElement.scrollHeight - last
      })
      // The content padding, plus the phone tab bar; never a screenful.
      expect(void_).toBeLessThanOrEqual(130)
    })
  }

  test('the rail is sticky and as tall as the viewport under the app bar, also when the page is scrolled', async ({ page }) => {
    await page.setViewportSize({ width: 1280, height: 800 })
    await open(page)
    await page.evaluate(() => window.scrollTo(0, 600))
    const rail = (await page.locator('.nav-rail').boundingBox())!
    expect(rail.y).toBeCloseTo(56, 0)
    expect(rail.y + rail.height).toBeCloseTo(800, 0)
  })

  test('a phone header shows its pills with words: "fail rate", "oldest 1h5xm"', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 812 })
    await open(page)
    // I6: one summary chip on a phone; its details are the pills, with their words.
    await page.getByTestId('shell-summary').click()
    const strip = page.getByTestId('shell-details')
    await expect(strip.locator('[data-chip="failure-rate"]')).toHaveText(/^\s*\d+\.\d+% lifetime\s*$/)
    await expect(strip.locator('[data-chip="oldest-pending"]')).toHaveText(/^\s*oldest \d+h\d+m\s*$/)
  })
})

test.describe('The chart reads as history', () => {
  test('a "now" marker on the right edge and a caption that says it is history', async ({ page }) => {
    await open(page)
    await expect(page.locator('.area-chart .now-label')).toHaveText('now')
    await expect(page.locator('.area-chart .now-line')).toHaveCount(1)
    await expect(page.locator('.chart-section .titles p')).toContainText('history up to now, not the current state')
    await expect(page.locator('.chart-section')).toContainText('over 1h')
  })

  test('under an All clear verdict the same chart still reads as history', async ({ page }) => {
    await calmStats(page)
    await open(page)
    await expect(page.locator('.verdict')).toHaveAttribute('data-state', 'calm')
    await expect(page.locator('.area-chart .now-label')).toBeVisible()
    await expect(page.locator('.chart-section .titles p')).toContainText('history')
  })
})

test.describe('Top queues: a real trend or no column', () => {
  test('each queue\'s sparkline is asked for once the queues are known, and draws that queue\'s data', async ({ page }) => {
    const asked: string[] = []
    page.on('request', (r) => {
      if (new URL(r.url()).pathname.endsWith('/GetStatsHistory')) asked.push(r.postDataJSON().queue ?? '')
    })
    await open(page)
    await expect.poll(() => asked.includes('default')).toBe(true)
    const ys = await page.locator('.top-queues tbody tr', { hasText: 'default' }).locator('polyline').getAttribute('points')
    const distinct = new Set(ys!.trim().split(/\s+/).map((p) => p.split(',')[1]))
    expect(distinct.size).toBeGreaterThan(1)
  })
})

test.describe('Numbers agree across pages', () => {
  test('a queue\'s backlog on Top queues is its backlog on Queues; the header backlog is their sum; the rates share one formula', async ({ page }) => {
    await open(page)
    await expect(page.locator('.top-queues tbody tr .queue-name a').first()).toBeVisible()
    const top = await page.locator('.top-queues tbody tr').evaluateAll((rows) => Object.fromEntries(rows.map((r) => [r.querySelector('.queue-name')!.textContent!.trim(), Number(r.querySelectorAll('td')[1].textContent!.replace(/,/g, ''))])))
    const headerBacklog = Number((await cell(page, 'backlog').locator('strong').innerText()).replace(/,/g, ''))
    const headerRate = await cell(page, 'failure-rate').locator('strong').innerText()
    await page.goto('/#/queues')
    // Real rows, not the skeleton rows that sit in the same tbody while the first read is in flight.
    await expect(page.locator('.queues-table tbody tr.skeleton-row')).toHaveCount(0)
    await expect(page.locator('.queues-table tbody tr .queue-link').first()).toBeVisible()
    const rows = await page.locator('.queues-table tbody tr').evaluateAll((rs) => rs.map((r) => ({
      name: r.querySelector('.queue-link')!.textContent!.trim(),
      backlog: Number(r.querySelector('[data-col="backlog"]')!.textContent!.replace(/,/g, '')),
      pending: Number(r.querySelector('[data-col="pending"]')!.textContent!.replace(/,/g, '')),
    })))
    for (const r of rows) expect(top[r.name], r.name).toBe(r.backlog)
    expect(rows.reduce((n, r) => n + r.backlog, 0)).toBe(headerBacklog)
    // Open work is more than pending: the two columns say different things, and each says which.
    expect(rows.some((r) => r.backlog > r.pending)).toBe(true)
    await expect(page.locator('.queues-table thead th', { hasText: 'Open work' })).toHaveAttribute('title', /pending \+ running \+ retrying \+ waiting jobs.*Running jobs are included.*Paused jobs are counted separately/)
    // The fleet rate is the formula over the footer's own totals.
    const t = await page.locator('.totals-footer').evaluate((el) => {
      const n = (w: string) => Number(Array.from(el.querySelectorAll('span')).find((s) => s.textContent!.trim().endsWith(w))!.querySelector('.num')!.textContent)
      return { failed: n('failed'), completed: n('completed'), cancelled: n('cancelled') }
    })
    const pct = (t.failed / (t.failed + t.completed + t.cancelled)) * 100
    expect(headerRate).toBe(`${pct.toFixed(pct >= 10 ? 1 : 2)}%`)
    // Every rate says what it is a rate of.
    for (const td of await page.locator('.queues-table td.rate').all()) await expect(td).toHaveAttribute('title', /^Lifetime failed \/ total: \d+ of \d+ finished jobs \(completed \+ failed \+ cancelled\)$/)
    await page.goto(DASH)
    await expect(cell(page, 'failure-rate')).toHaveAttribute('title', /^Lifetime failed \/ total: \d+ of \d+ finished jobs/)
  })
})

test.describe('Recent failures at 375', () => {
  test.use({ viewport: { width: 375, height: 812 } })

  test('where and when stay beside the job they belong to, not floated to the far edge', async ({ page }) => {
    await open(page)
    const first = page.locator('.recent-failures a.failure-link').first()
    const metaLeft = await first.locator('.f-meta').evaluate((e) => e.getBoundingClientRect().left - e.closest('a')!.getBoundingClientRect().left)
    expect(metaLeft).toBeLessThan(150)
  })
})
