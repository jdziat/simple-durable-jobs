import { expect, test, type Page } from '@playwright/test'
import { JOBS } from './helpers/seed-data'

// The final accessibility guards, run on every route:
//  1. no horizontal page overflow at 320, 375, 768, 1024, 1280 and 1440, in both themes;
//  2. a keyboard Tab walk: every stop is a visible, named element on screen, and shows a focus indicator of at
//     least 2px that is at least 3:1 against what it is drawn on (own outline, or the row/card that rings it);
//  3. one h1, no skipped heading levels, one main landmark, a lang and a per-route title.
// Read-only against the shared seed: nothing here mutates a job. The Tab walk does not press Enter or Space.

const ROUTES: Array<[string, string]> = [
  ['dashboard', '/#/'],
  ['jobs', '/#/jobs?all=1'],
  ['jobs (needs attention)', '/#/jobs?status=attention'],
  ['job (failed)', `/#/jobs/${JOBS.FAILED_4}`],
  ['job (running)', `/#/jobs/${JOBS.RUNNING_1}`],
  ['workflows', '/#/workflows'],
  ['workflow detail', `/#/workflows/${JOBS.WORKFLOW_ROOT}`],
  ['queues', '/#/queues'],
  ['scheduled', '/#/scheduled'],
  ['components', '/#/components'],
]

const WIDTHS = [320, 375, 768, 1024, 1280, 1440]
const THEMES = ['dark', 'light'] as const

/** The page's own loading placeholders: skeleton rows and cards, and anything labelled "Loading ...". */
const LOADING = '[aria-label^="Loading"], tr.skeleton-row, .skeleton-card, .sk-cell, .skeleton-block'

async function openRoute(page: Page, url: string) {
  await page.goto(url)
  await expect(page.locator('h1').first()).toBeVisible({ timeout: 15_000 })
  // Settled means no loading placeholder is left on the page (the first reads have landed), a state, not a duration.
  // (The component gallery shows placeholders on purpose, so it has none to wait for.)
  if (!url.includes('/components')) await expect(page.locator(LOADING)).toHaveCount(0, { timeout: 15_000 })
}

async function setTheme(page: Page, theme: 'dark' | 'light') {
  await page.addInitScript((t) => { try { localStorage.setItem('blackbox-theme', t) } catch { /* storage blocked */ } }, theme)
}

test.describe('no horizontal page overflow, every route, every width, both themes', () => {
  for (const theme of THEMES) {
    for (const w of WIDTHS) {
      test(`${theme} @${w}`, async ({ page }) => {
        await setTheme(page, theme)
        await page.setViewportSize({ width: w, height: 800 })
        const bad: string[] = []
        for (const [name, url] of ROUTES) {
          await page.goto('about:blank')
          await openRoute(page, url)
          const over = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)
          if (over > 0) {
            const culprits = await page.evaluate(() => {
              const w = document.documentElement.clientWidth
              return Array.from(document.body.querySelectorAll('*'))
                .filter((e) => { const r = e.getBoundingClientRect(); return r.width > 0 && r.right > w + 1 })
                .slice(0, 3).map((e) => `${e.tagName.toLowerCase()}.${(e as HTMLElement).className}`)
            })
            bad.push(`${name}: ${over}px (${culprits.join(', ')})`)
          }
        }
        expect(bad, `routes that scroll sideways at ${w}px`).toEqual([])
      })
    }
  }
})

test.describe('200% zoom and 400% zoom reflow (viewport halved / quartered at the same device size)', () => {
  for (const [label, w] of [['200%', 640], ['400%', 320]] as const) {
    test(label, async ({ browser }) => {
      const ctx = await browser.newContext({ viewport: { width: w, height: 480 }, deviceScaleFactor: 1280 / w })
      const page = await ctx.newPage()
      const bad: string[] = []
      for (const [name, url] of ROUTES) {
        await page.goto('about:blank')
        await openRoute(page, url)
        const over = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)
        if (over > 0) bad.push(`${name}: ${over}px`)
      }
      await ctx.close()
      expect(bad).toEqual([])
    })
  }
})

/** The in-page measurement of the focused element. Runs after every Tab. */
function describeFocus() {
  const cv = document.createElement('canvas')
  cv.width = cv.height = 1
  const cx = cv.getContext('2d', { willReadFrequently: true })!
  const rgba = (c: string): number[] => {
    cx.clearRect(0, 0, 1, 1)
    cx.fillStyle = '#000'
    cx.fillStyle = c
    cx.fillRect(0, 0, 1, 1)
    const d = cx.getImageData(0, 0, 1, 1).data
    return [d[0], d[1], d[2], d[3] / 255]
  }
  const over = (t: number[], b: number[]) => [t[0] * t[3] + b[0] * (1 - t[3]), t[1] * t[3] + b[1] * (1 - t[3]), t[2] * t[3] + b[2] * (1 - t[3]), 1]
  const lum = (c: number[]) => { const f = (v: number) => { v /= 255; return v <= 0.03928 ? v / 12.92 : Math.pow((v + 0.055) / 1.055, 2.4) }; return 0.2126 * f(c[0]) + 0.7152 * f(c[1]) + 0.0722 * f(c[2]) }
  const ratio = (a: number[], b: number[]) => { const l1 = lum(a); const l2 = lum(b); return (Math.max(l1, l2) + 0.05) / (Math.min(l1, l2) + 0.05) }
  const bgOf = (el: Element) => {
    const stack: number[][] = []
    let unknown = false
    for (let e: Element | null = el; e; e = e.parentElement) {
      const cs = getComputedStyle(e)
      if (cs.backgroundImage && cs.backgroundImage !== 'none') unknown = true
      const c = rgba(cs.backgroundColor)
      if (c[3] > 0) { stack.push(c); if (c[3] >= 1) break }
    }
    let base = rgba(getComputedStyle(document.documentElement).backgroundColor)
    if (base[3] === 0) base = [255, 255, 255, 1]
    let out = base
    for (let i = stack.length - 1; i >= 0; i--) out = over(stack[i], out)
    return { c: out, unknown }
  }
  const nameOf = (el: HTMLElement): string => {
    const al = el.getAttribute('aria-label')
    if (al?.trim()) return al.trim()
    const lb = el.getAttribute('aria-labelledby')
    if (lb) { const t = lb.split(/\s+/).map((i) => document.getElementById(i)?.textContent?.trim() ?? '').join(' ').trim(); if (t) return t }
    const labels = (el as HTMLInputElement).labels
    if (labels && labels.length) { const t = Array.from(labels).map((l) => l.textContent?.trim() ?? '').join(' ').trim(); if (t) return t }
    const tx = (el.innerText || el.textContent || '').trim()
    if (tx) return tx
    return el.getAttribute('title') ?? ''
  }
  const el = document.activeElement as HTMLElement | null
  if (!el || el === document.body || el === document.documentElement) return { end: true as const }
  const r = el.getBoundingClientRect()
  const cs = getComputedStyle(el)
  const visible = r.width > 0 && r.height > 0 && cs.visibility !== 'hidden' && cs.display !== 'none' && parseFloat(cs.opacity) > 0
  type Ring = { kind: string; w: number; colour: number[] }
  let ring: Ring | null = null
  let host: Element = el
  const ow = parseFloat(cs.outlineWidth)
  if (cs.outlineStyle !== 'none' && ow >= 2) ring = { kind: 'outline', w: ow, colour: rgba(cs.outlineColor) }
  if (!ring && cs.boxShadow && cs.boxShadow !== 'none') {
    const m = cs.boxShadow.match(/(rgba?\([^)]*\)|color\([^)]*\))\s+0px\s+0px\s+0px\s+(\d+(?:\.\d+)?)px/)
    if (m && parseFloat(m[2]) >= 2) ring = { kind: 'shadow', w: parseFloat(m[2]), colour: rgba(m[1]) }
  }
  if (!ring) {
    // The row or card that rings its focused child (tr:has(:focus-visible), .card:has(:focus-visible)).
    let e: Element | null = el.parentElement
    for (let i = 0; e && i < 6; e = e.parentElement, i++) {
      const c2 = getComputedStyle(e)
      if (c2.outlineStyle !== 'none' && parseFloat(c2.outlineWidth) >= 2) { ring = { kind: 'container', w: parseFloat(c2.outlineWidth), colour: rgba(c2.outlineColor) }; host = e; break }
    }
  }
  const surround = ring && ring.kind !== 'shadow' && parseFloat(getComputedStyle(host).outlineOffset) >= 0 ? bgOf(host.parentElement ?? host) : bgOf(host)
  const contrast = ring ? ratio(over(ring.colour, surround.c), surround.c) : 0
  const vw = document.documentElement.clientWidth
  return {
    end: false as const,
    sel: `${el.tagName.toLowerCase()}${el.id ? `#${el.id}` : ''}${typeof el.className === 'string' && el.className.trim() ? `.${el.className.trim().split(/\s+/).slice(0, 2).join('.')}` : ''}`,
    name: nameOf(el),
    visible,
    onScreen: r.right > 0 && r.left < vw + 1 && r.bottom > 0,
    ringW: ring ? ring.w : 0,
    ringKind: ring ? ring.kind : 'none',
    contrast: Math.round(contrast * 100) / 100,
    unknownBg: surround.unknown,
  }
}

const TAB_LIMIT = 220

test.describe('keyboard Tab walk: every stop is visible, named, on screen and shows a focus ring (>= 2px, >= 3:1)', () => {
  for (const theme of THEMES) {
    for (const w of [1280, 375]) {
      test(`${theme} @${w}`, async ({ page }) => {
        test.setTimeout(240_000)
        await setTheme(page, theme)
        await page.setViewportSize({ width: w, height: 800 })
        const problems: string[] = []
        const counts: Record<string, number> = {}
        for (const [name, url] of ROUTES) {
          await page.goto('about:blank')
          await openRoute(page, url)
          await page.evaluate(() => { (document.activeElement as HTMLElement | null)?.blur(); window.scrollTo(0, 0) })
          let stops = 0
          const seen = new Set<string>()
          for (let i = 0; i < TAB_LIMIT; i++) {
            await page.keyboard.press('Tab')
            // Measure the settled state: a control that slides in on focus (the skip link) is mid-transition for a
            // moment, and looks off screen until it lands. Only this element's transitions are awaited (a looping
            // animation elsewhere never finishes).
            await page.evaluate(() => Promise.all(((document.activeElement as HTMLElement | null)?.getAnimations?.() ?? []).filter((a) => a.constructor.name === 'CSSTransition').map((a) => a.finished.catch(() => undefined))))
            const f = await page.evaluate(describeFocus)
            if (f.end) break
            stops++
            const key = `${f.sel}|${f.name}`
            const where = `${name}: ${f.sel} "${f.name.slice(0, 28)}"`
            if (!f.visible) problems.push(`${where}: focus landed on an invisible element`)
            else if (!f.onScreen) problems.push(`${where}: focused element is off screen`)
            else if (f.ringW < 2) problems.push(`${where}: no focus indicator of 2px or more`)
            else if (f.contrast < 3 && !f.unknownBg) problems.push(`${where}: focus ring contrast ${f.contrast}:1 (needs 3:1)`)
            if (f.visible && !f.name) problems.push(`${where}: no accessible name`)
            // Back at the first stop: the walk has wrapped.
            if (seen.has(key) && stops > 4 && key === [...seen][0]) break
            seen.add(key)
          }
          counts[name] = stops
          // A route with controls has stops; the Tab walk must have gone through them.
          expect(stops, `${name}: the walk found tab stops`).toBeGreaterThan(5)
          expect(stops, `${name}: the walk ended (no keyboard trap)`).toBeLessThan(TAB_LIMIT)
        }
        expect(problems).toEqual([])
      })
    }
  }
})

// The component gallery (#/components) is a developer smoke route: it renders sample headers and several demo
// navs side by side on purpose, so heading order and landmark uniqueness are checked on the product routes only.
const PRODUCT_ROUTES = ROUTES.filter(([name]) => name !== 'components')

test.describe('landmarks, headings, language and title on every route', () => {
  for (const [name, url] of PRODUCT_ROUTES) {
    test(name, async ({ page }) => {
      await openRoute(page, url)
      expect(await page.locator('h1').count()).toBe(1)
      const levels = await page.evaluate(() => Array.from(document.querySelectorAll('h1,h2,h3,h4,h5,h6')).filter((h) => (h as HTMLElement).offsetParent !== null).map((h) => Number(h.tagName[1])))
      for (let i = 1; i < levels.length; i++) expect(levels[i] - levels[i - 1], `heading levels ${levels.join(',')}`).toBeLessThanOrEqual(1)
      await expect(page.locator('main, [role=main]')).toHaveCount(1)
      await expect(page.locator('html')).toHaveAttribute('lang', /^[a-z]{2}/)
      const title = await page.title()
      expect(title.length).toBeGreaterThan('Durable Jobs'.length)
      // Every control has an accessible name.
      const unnamed = await page.evaluate(() => {
        const out: string[] = []
        for (const e of Array.from(document.querySelectorAll('a[href],button,input:not([type=hidden]),select,textarea,summary,[role=button],[role=menuitem],[role=checkbox],[role=treeitem]'))) {
          const el = e as HTMLElement
          if (el.offsetParent === null && getComputedStyle(el).position !== 'fixed') continue
          const labels = (el as HTMLInputElement).labels
          const n = el.getAttribute('aria-label') || el.getAttribute('aria-labelledby') || (labels && labels.length ? 'label' : '') || (el.innerText || '').trim() || el.getAttribute('title') || ''
          if (!n) out.push(`${el.tagName.toLowerCase()}.${el.className}`)
        }
        return out
      })
      expect(unnamed).toEqual([])
    })
  }
})

test.describe('reduced motion and forced colours', () => {
  test('prefers-reduced-motion: no running animation or transition on any route', async ({ browser }) => {
    const ctx = await browser.newContext({ viewport: { width: 1280, height: 800 }, reducedMotion: 'reduce' })
    const page = await ctx.newPage()
    const bad: string[] = []
    for (const [name, url] of ROUTES) {
      await page.goto('about:blank')
      await openRoute(page, url)
      const r = await page.evaluate(() => {
        const out: string[] = []
        for (const e of Array.from(document.querySelectorAll('*'))) {
          for (const pe of [null, '::before', '::after'] as const) {
            const cs = getComputedStyle(e, pe)
            if (cs.animationName !== 'none' && parseFloat(cs.animationDuration) > 0.01) out.push(`${e.tagName}.${(e as HTMLElement).className}${pe ?? ''} animation ${cs.animationName}`)
            if (cs.transitionDuration.split(',').some((d) => parseFloat(d) > 0.01)) out.push(`${e.tagName}.${(e as HTMLElement).className}${pe ?? ''} transition ${cs.transitionDuration}`)
          }
        }
        return out.slice(0, 4)
      })
      for (const line of r) bad.push(`${name}: ${line}`)
    }
    await ctx.close()
    expect(bad).toEqual([])
  })

  test('forced colours: every route still renders its h1 and its focus indicator is not removed', async ({ browser }) => {
    const ctx = await browser.newContext({ viewport: { width: 1280, height: 800 }, forcedColors: 'active' })
    const page = await ctx.newPage()
    for (const [name, url] of ROUTES) {
      await page.goto('about:blank')
      await openRoute(page, url)
      expect(await page.evaluate(() => matchMedia('(forced-colors: active)').matches), name).toBe(true)
      await page.keyboard.press('Tab')
      await page.keyboard.press('Tab')
      const ring = await page.evaluate(() => { const e = document.activeElement as HTMLElement; const cs = getComputedStyle(e); return { style: cs.outlineStyle, w: parseFloat(cs.outlineWidth) } })
      expect(ring.style, `${name}: the focused control keeps an outline in forced colours`).not.toBe('none')
      expect(ring.w, name).toBeGreaterThanOrEqual(1)
    }
    await ctx.close()
  })

  test('prefers-color-scheme picks the default theme when none is stored', async ({ browser }) => {
    for (const scheme of ['dark', 'light'] as const) {
      const ctx = await browser.newContext({ viewport: { width: 1280, height: 800 }, colorScheme: scheme })
      const page = await ctx.newPage()
      await page.goto('/#/')
      await expect(page.locator('h1')).toBeVisible()
      expect(await page.evaluate(() => document.documentElement.getAttribute('data-theme'))).toBe(scheme)
      await ctx.close()
    }
  })
})

test.describe('pointer targets are at least 24 by 24 CSS px (WCAG 2.5.8), on every product route', () => {
  for (const w of [1280, 375]) {
    test(`@${w}`, async ({ page }) => {
      await page.setViewportSize({ width: w, height: 800 })
      const small: string[] = []
      for (const [name, url] of PRODUCT_ROUTES) {
        await page.goto('about:blank')
        await openRoute(page, url)
        const found = await page.evaluate(() => {
          const out: string[] = []
          const visible = (e: Element) => { const r = e.getBoundingClientRect(); const cs = getComputedStyle(e); return r.width > 0 && r.height > 0 && cs.visibility !== 'hidden' && cs.display !== 'none' }
          for (const e of Array.from(document.querySelectorAll('a[href],button,input:not([type=hidden]),select,summary,[role=button],[role=menuitem],[role=checkbox],[role=radio]'))) {
            if (!visible(e)) continue
            const r = e.getBoundingClientRect()
            if (r.width >= 24 && r.height >= 24) continue
            // A link inside a sentence is exempt (the inline exception); a disabled control is not a target.
            if (e.tagName === 'A' && getComputedStyle(e).display === 'inline') continue
            if ((e as HTMLButtonElement).disabled) continue
            // A checkbox is its label's target when the label is big enough.
            const input = e as HTMLInputElement
            if (input.type === 'checkbox' || input.type === 'radio') {
              const label = e.closest('label') ?? (e.id ? document.querySelector(`label[for="${e.id}"]`) : null)
              const lb = label?.getBoundingClientRect()
              if (lb && lb.width >= 24 && lb.height >= 24) continue
            }
            out.push(`${e.tagName.toLowerCase()}.${(e as HTMLElement).className} ${Math.round(r.width)}x${Math.round(r.height)} "${((e as HTMLElement).innerText || e.getAttribute('aria-label') || '').trim().slice(0, 24)}"`)
          }
          return out
        })
        for (const f of found) small.push(`${name}: ${f}`)
      }
      expect(small).toEqual([])
    })
  }
})

test.describe('text contrast by USAGE (the token gate measures pairs, not what is drawn)', () => {
  for (const theme of THEMES) {
    test(`the count on the active Jobs preset is >= 4.5:1 (${theme})`, async ({ page }) => {
      await setTheme(page, theme)
      await openRoute(page, '/#/jobs?status=attention')
      const ratio = await page.evaluate(() => {
        const cv = document.createElement('canvas')
        cv.width = cv.height = 1
        const cx = cv.getContext('2d', { willReadFrequently: true })!
        const rgba = (c: string) => { cx.clearRect(0, 0, 1, 1); cx.fillStyle = '#000'; cx.fillStyle = c; cx.fillRect(0, 0, 1, 1); const d = cx.getImageData(0, 0, 1, 1).data; return [d[0], d[1], d[2], d[3] / 255] }
        const lum = (c: number[]) => { const f = (v: number) => { v /= 255; return v <= 0.03928 ? v / 12.92 : Math.pow((v + 0.055) / 1.055, 2.4) }; return 0.2126 * f(c[0]) + 0.7152 * f(c[1]) + 0.0722 * f(c[2]) }
        const n = document.querySelector('.preset[aria-pressed="true"] .n') as HTMLElement
        const btn = n.closest('.preset') as HTMLElement
        let fg = rgba(getComputedStyle(n).color)
        const bg = rgba(getComputedStyle(btn).backgroundColor)
        let opacity = 1
        for (let e: HTMLElement | null = n; e; e = e.parentElement) opacity *= parseFloat(getComputedStyle(e).opacity)
        const a = fg[3] * opacity
        fg = [fg[0] * a + bg[0] * (1 - a), fg[1] * a + bg[1] * (1 - a), fg[2] * a + bg[2] * (1 - a), 1]
        const l1 = lum(fg)
        const l2 = lum(bg)
        return (Math.max(l1, l2) + 0.05) / (Math.min(l1, l2) + 0.05)
      })
      expect(ratio).toBeGreaterThanOrEqual(4.5)
    })
  }
})

test('aria-live: an idle Dashboard writes to live regions at most twice in 15 seconds', async ({ page }) => {
  test.setTimeout(60_000)
  await openRoute(page, '/#/')
  await page.evaluate(() => {
    const w = window as unknown as { __live: string[] }
    w.__live = []
    const region = (n: Node): Element | null => {
      for (let e: Element | null = n.nodeType === 1 ? (n as Element) : n.parentElement; e; e = e.parentElement) {
        const al = e.getAttribute('aria-live')
        if (al === 'polite' || al === 'assertive') return e
        if (al === 'off') return null
        const role = e.getAttribute('role')
        if (role === 'status' || role === 'alert' || role === 'log') return e
      }
      return null
    }
    new MutationObserver((ms) => {
      for (const m of ms) {
        if (m.type !== 'childList' && m.type !== 'characterData') continue
        const e = region(m.target)
        if (e) w.__live.push(`${e.getAttribute('data-testid') ?? e.className}: ${(m.target.textContent ?? '').slice(0, 30)}`)
      }
    }).observe(document.body, { subtree: true, childList: true, characterData: true })
  })
  // The measurement IS a duration: how many live-region writes happen in 15 idle seconds.
  await page.waitForTimeout(15_000)
  const live = await page.evaluate(() => (window as unknown as { __live: string[] }).__live)
  expect(live.length, JSON.stringify(live)).toBeLessThanOrEqual(2)
})
