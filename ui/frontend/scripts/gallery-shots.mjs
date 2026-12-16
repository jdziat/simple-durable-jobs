#!/usr/bin/env node
// Screenshot helper for the component gallery (#/components). Serves nothing:
// point it at an already-running server (the e2e test server, port 8137).
//   node scripts/gallery-shots.mjs <BASE_URL> <OUT_DIR>
// Writes:
//   gallery-{dark,light}-{1280,375}-NN.png  scroll-and-shoot 900px slices
//   state-{theme}-{target}-{rest,hover,focus,active}.png  forced-state frames
import { mkdirSync, readdirSync } from 'node:fs'
import { join } from 'node:path'
import { chromium } from 'playwright-core'

const [base, outDir] = process.argv.slice(2)
if (!base || !outDir) {
  console.error('usage: gallery-shots.mjs <BASE_URL> <OUT_DIR>')
  process.exit(2)
}
mkdirSync(outDir, { recursive: true })
const url = `${base.replace(/\/$/, '')}/#/components`
const VARIANTS = ['primary', 'secondary', 'ghost', 'destructive']
const pad = 16

async function open(browser, theme, width) {
  const ctx = await browser.newContext({ viewport: { width, height: 900 } })
  const page = await ctx.newPage()
  await page.addInitScript(t => { try { localStorage.setItem('blackbox-theme', t) } catch {} }, theme)
  await page.goto(url)
  await page.evaluate(t => document.documentElement.setAttribute('data-theme', t), theme)
  await page.waitForSelector('[data-testid="pane-dark"]')
  await page.waitForTimeout(500)
  // Nav links change the hash on press and remount the gallery; the :active
  // frame only needs the pressed paint, so swallow the navigation.
  await page.evaluate(() => {
    document.addEventListener('click', e => { if (e.target instanceof Element && e.target.closest('.frame-body a')) e.preventDefault() }, true)
  })
  return { ctx, page }
}

async function slices(page, theme, width) {
  const total = await page.evaluate(() => document.documentElement.scrollHeight)
  const overflow = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)
  if (overflow > 0) console.warn(`WARN horizontal overflow ${overflow}px at ${width} (${theme})`)
  for (let i = 0, y = 0; y < total; i++, y += 900) {
    await page.evaluate(top => window.scrollTo(0, top), y)
    await page.waitForTimeout(80)
    await page.screenshot({ path: join(outDir, `gallery-${theme}-${width}-${String(i + 1).padStart(2, '0')}.png`) })
  }
  await page.evaluate(() => window.scrollTo(0, 0))
}

async function frame(page, locator, file) {
  await locator.scrollIntoViewIfNeeded()
  const box = await locator.boundingBox()
  if (!box) throw new Error(`no box for ${file}`)
  const vp = page.viewportSize()
  const x = Math.max(0, box.x - pad)
  const y = Math.max(0, box.y - pad)
  await page.screenshot({
    path: join(outDir, file),
    clip: { x, y, width: Math.min(vp.width - x, box.width + pad * 2), height: box.height + pad * 2 },
  })
}

async function states(page, theme, name, locator) {
  await page.mouse.move(0, 0)
  await page.evaluate(() => document.activeElement?.blur())
  await frame(page, locator, `state-${theme}-${name}-rest.png`)
  await locator.hover()
  await frame(page, locator, `state-${theme}-${name}-hover.png`)
  await page.mouse.down()
  await frame(page, locator, `state-${theme}-${name}-active.png`)
  await page.mouse.up()
  await page.mouse.move(0, 0)
  // Tab first so the page is in keyboard modality, then focus matches :focus-visible.
  await page.keyboard.press('Tab')
  await locator.focus()
  await frame(page, locator, `state-${theme}-${name}-focus.png`)
  await page.evaluate(() => document.activeElement?.blur())
}

const browser = await chromium.launch()
try {
  for (const theme of ['dark', 'light']) {
    for (const width of [1280, 375]) {
      const { ctx, page } = await open(browser, theme, width)
      await slices(page, theme, width)
      if (width === 1280) {
        const pane = page.locator(`[data-testid="pane-${theme}"]`)
        const rows = pane.locator('.cluster.row')
        for (let i = 0; i < VARIANTS.length; i++) {
          const first = rows.nth(i).locator('button').first()
          if (await first.count()) await states(page, theme, `button-${VARIANTS[i]}`, first)
        }
        await states(page, theme, 'input', pane.locator('input').first())
        await states(page, theme, 'select', pane.locator('select').first())
        await states(page, theme, 'segmented', pane.locator('[role="radio"][aria-checked="false"]').first())
        await states(page, theme, 'navlink', page.getByTestId('rail-frame').locator('.nav-rail a').nth(1))
        // Inactive item (Queues): rest + hover.
        const queues = page.getByTestId('rail-frame').locator('.nav-rail a[href="#/queues"]')
        await page.mouse.move(0, 0)
        await frame(page, queues, `state-${theme}-navlink-inactive-rest.png`)
        await queues.hover()
        await frame(page, queues, `state-${theme}-navlink-inactive-hover.png`)
        await page.mouse.move(0, 0)
        // Badge states (none / failed / paused / capped / expanded) as one frame.
        await frame(page, page.getByTestId('rail-states'), `state-${theme}-rail-badges.png`)
        // Collapsed-rail label flyout on hover.
        await page.getByTestId('rail-frame').locator('.nav-rail a').nth(1).hover()
        await frame(page, page.getByTestId('rail-frame'), `state-${theme}-rail-flyout.png`)
        await page.mouse.move(0, 0)
        // A native <select> menu cannot be screenshotted; frame the focused control.
        const sel = pane.locator('select').first()
        await page.keyboard.press('Tab')
        await sel.focus()
        await frame(page, sel, `state-${theme}-select-focused.png`)
        await page.evaluate(() => document.activeElement?.blur())
      }
      await ctx.close()
    }
  }
} finally {
  await browser.close()
}
for (const f of readdirSync(outDir).sort()) console.log(join(outDir, f))
