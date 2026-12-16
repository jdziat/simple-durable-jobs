#!/usr/bin/env node
// WCAG 2.2 contrast check for the token layer in src/app.css.
// Parses the real CSS (no duplicated palette) and measures every text,
// status and focus pair in both themes. Exits 1 if any pair fails.
//   text pairs    >= 4.5:1  (SC 1.4.3)
//   non-text pairs >= 3:1   (SC 1.4.11: focus ring, status borders/icons)
import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { dirname, join } from 'node:path'

const here = dirname(fileURLToPath(import.meta.url))
const css = readFileSync(join(here, '..', 'src', 'app.css'), 'utf8')

// The selector can appear in several rules (palette, derived tokens,
// color-scheme). Only the rule that defines the palette (--bg-base) counts;
// matching the wrong one would silently measure the wrong theme.
function block(selectorRe, marker = '--bg-base') {
  const re = new RegExp(selectorRe + '\\s*\\{([^}]*)\\}', 'g')
  for (const m of css.matchAll(re)) {
    if (!new RegExp(marker + '\\s*:').test(m[1])) continue
    const vars = {}
    for (const d of m[1].matchAll(/(--[\w-]+)\s*:\s*([^;]+);/g)) vars[d[1]] = d[2].trim()
    return vars
  }
  throw new Error(`palette block not found: ${selectorRe}`)
}

const themes = {
  dark: block(String.raw`:root,\s*\[data-theme="dark"\]`),
  light: block(String.raw`\[data-theme="light"\]`),
}
// Role aliases (--text, --text-muted, --danger-text ...) live in a shared derived
// block and resolve through var() against whichever palette they are merged with.
const derived = block(String.raw`:root,\s*\[data-theme="dark"\],\s*\[data-theme="light"\]`, '--surface')
if (themes.dark['--bg-base'] === themes.light['--bg-base']) {
  throw new Error('dark and light palettes are identical: wrong block matched')
}

// Resolve a token name or CSS colour expression to a concrete {r,g,b,a}.
// Handles var(--x), #rrggbb, rgb[a](), and color-mix(in srgb, A p%, B[ p%]).
function splitArgs(str) {
  const out = []
  let depth = 0
  let cur = ''
  for (const ch of str) {
    if (ch === '(') depth++
    if (ch === ')') depth--
    if (ch === ',' && depth === 0) {
      out.push(cur.trim())
      cur = ''
    } else cur += ch
  }
  out.push(cur.trim())
  return out
}

function color(vars, expr, depth = 0) {
  if (depth > 12) throw new Error(`token reference too deep: ${expr}`)
  expr = expr.trim()
  let m = expr.match(/^var\((--[\w-]+)\)$/)
  if (m) {
    if (vars[m[1]] === undefined) throw new Error(`undefined token ${m[1]}`)
    return color(vars, vars[m[1]], depth + 1)
  }
  m = expr.match(/^color-mix\((.*)\)$/)
  if (m) {
    const [space, a, b] = splitArgs(m[1])
    if (space !== 'in srgb') throw new Error(`unsupported color-mix space: ${space}`)
    const side = (part) => {
      const pm = part.match(/^(.*?)(?:\s+([\d.]+)%)?$/)
      return { c: color(vars, pm[1], depth + 1), p: pm[2] === undefined ? null : +pm[2] / 100 }
    }
    const A = side(a)
    const B = side(b)
    let pa = A.p
    let pb = B.p
    if (pa === null && pb === null) pa = pb = 0.5
    else if (pa === null) pa = 1 - pb
    else if (pb === null) pb = 1 - pa
    const sum = pa + pb
    pa /= sum
    pb /= sum
    const mix = (x, y) => x * pa + y * pb
    return { r: mix(A.c.r, B.c.r), g: mix(A.c.g, B.c.g), b: mix(A.c.b, B.c.b), a: (A.c.a * pa + B.c.a * pb) }
  }
  return parse(expr)
}

function resolve(vars, name) {
  return color(vars, name.startsWith('--') ? `var(${name})` : name)
}

function parse(color) {
  let m = color.match(/^#([0-9a-f]{6})$/i)
  if (m) {
    const n = parseInt(m[1], 16)
    return { r: (n >> 16) & 255, g: (n >> 8) & 255, b: n & 255, a: 1 }
  }
  m = color.match(/^rgba?\(\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)\s*(?:,\s*([\d.]+))?\s*\)$/)
  if (m) return { r: +m[1], g: +m[2], b: +m[3], a: m[4] === undefined ? 1 : +m[4] }
  throw new Error(`cannot parse color: ${color}`)
}

function over(fg, bg) {
  return {
    r: fg.r * fg.a + bg.r * (1 - fg.a),
    g: fg.g * fg.a + bg.g * (1 - fg.a),
    b: fg.b * fg.a + bg.b * (1 - fg.a),
    a: 1,
  }
}

function lum({ r, g, b }) {
  const f = (c) => {
    c /= 255
    return c <= 0.03928 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4
  }
  return 0.2126 * f(r) + 0.7152 * f(g) + 0.0722 * f(b)
}

function hslL({ r, g, b }) {
  const hi = Math.max(r, g, b) / 255
  const lo = Math.min(r, g, b) / 255
  return ((hi + lo) / 2) * 100
}

function ratio(fgC, bgC) {
  const bg = over(bgC, { r: 255, g: 255, b: 255, a: 1 })
  const fg = over(fgC, bg)
  const [a, b] = [lum(fg), lum(bg)].sort((x, y) => y - x)
  return (a + 0.05) / (b + 0.05)
}

const TEXT = 4.5
const UI = 3

// [foreground token, background token, minimum, description]
const surfaces = ['--bg-base', '--bg-raised', '--bg-sunken']
const pairs = []
for (const bg of surfaces) {
  pairs.push(['--fg-primary', bg, TEXT, 'primary text'])
  pairs.push(['--fg-secondary', bg, TEXT, 'secondary text'])
  pairs.push(['--fg-muted', bg, TEXT, 'muted text'])
  pairs.push(['--accent-text', bg, TEXT, 'accent as link/text on surface'])
  pairs.push(['--focus-ring', bg, UI, 'focus ring (non-text)'])
}
for (const role of ['danger', 'warn', 'info', 'ok', 'neutral', 'purple', 'paused']) {
  pairs.push([`--sig-${role}`, `--sig-${role}-bg`, TEXT, `${role} badge text on its tint`])
  for (const bg of surfaces) pairs.push([`--sig-${role}`, bg, TEXT, `${role} text on surface`])
}
pairs.push(['--on-accent', '--accent', TEXT, 'text on accent button'])
pairs.push(['--sig-danger', '--bg-raised', TEXT, 'destructive button text'])
pairs.push(['--bg-raised', '--sig-danger', TEXT, 'solid destructive button text (surface on danger fill)'])
// Status borders carry meaning (dashed dead-letter, toast edges).
for (const role of ['danger', 'warn', 'info', 'ok']) {
  pairs.push([`--sig-${role}`, '--bg-base', UI, `${role} border/icon (non-text)`])
}

// Role aliases are what components actually use; measure them through var().
for (const bg of ['--surface', '--surface-raised', '--surface-sunken']) {
  for (const fg of ['--text', '--text-secondary', '--text-muted', '--danger-text', '--success-text', '--warning-text', '--info-text']) {
    pairs.push([fg, bg, TEXT, `role alias ${fg} on ${bg}`])
  }
}
for (const r of ['danger', 'success', 'warning', 'info']) {
  pairs.push([`--${r}-text`, `--${r}-bg`, TEXT, `${r} alias text on its tint`])
}

// Form controls. Light inputs sat on the page with no visible edge; the border
// is a UI component boundary (SC 1.4.11, 3:1) and placeholder is text (4.5:1).
for (const bg of ['--bg-base', '--bg-raised']) {
  pairs.push(['--input-border', bg, UI, 'input border vs page/surface (non-text)'])
}
pairs.push(['--placeholder', '--input-bg', TEXT, 'placeholder on input background'])
pairs.push(['--text', '--input-bg', TEXT, 'input value on input background'])
pairs.push(['--input-border', '--input-bg', UI, 'input border vs input background (non-text)'])

// Loading placeholders (skeletons) must be visible against the page and the raised surface they sit on.
const SKELETON = 1.5
pairs.push(['--skeleton', '--bg-base', SKELETON, 'loading placeholder vs page (non-text)'])
pairs.push(['--skeleton', '--bg-raised', SKELETON, 'loading placeholder vs raised surface (non-text)'])

// Shell: active nav tile (NavRail.svelte) and status chips (ShellStatus.svelte).
const NAV_ACTIVE_FILL = 'color-mix(in srgb, var(--accent) 14%, var(--bg-base))'
pairs.push(['--accent', '--bg-base', UI, 'active nav bar vs rail surface (non-text)'])
pairs.push(['--fg-primary', NAV_ACTIVE_FILL, TEXT, 'active nav label on its tile fill'])
pairs.push(['--accent', NAV_ACTIVE_FILL, UI, 'active nav bar vs its tile fill (non-text)'])
// The "Lists paused" toggle: its dashed warn edge against the warn-tinted fill it sits on (Ticker.svelte .live-toggle.paused).
// FrozenNotice.svelte: body and detail text on its warn-tinted fill.
const FROZEN_FILL = 'color-mix(in srgb, var(--sig-warn) 12%, var(--bg-base))'
pairs.push(['--fg-primary', FROZEN_FILL, TEXT, 'frozen notice text on its tinted fill'])
pairs.push(['--fg-secondary', FROZEN_FILL, TEXT, 'frozen notice detail on its tinted fill'])
pairs.push(['--fg-primary', 'color-mix(in srgb, var(--sig-warn) 18%, var(--bg-raised))', TEXT, 'paused toggle label on its tinted fill'])
pairs.push(['--sig-warn', 'color-mix(in srgb, var(--sig-warn) 18%, var(--bg-raised))', UI, 'paused toggle edge vs its tinted fill (non-text)'])

// Button hover/active mixes are read from Button.svelte so the check cannot
// drift from the real declarations.
const buttonCss = readFileSync(join(here, '..', 'src', 'lib', 'components', 'Button.svelte'), 'utf8')
const buttonStates = {}
for (const m of buttonCss.matchAll(/\.(primary|destructive|secondary|ghost):(hover|active):not\(:disabled\)\s*\{([^}]*)\}/g)) {
  const bgDecl = m[3].match(/background:\s*([^;]+);/)
  const fgDecl = m[3].match(/(?:^|[;\s])color:\s*([^;]+);/)
  if (bgDecl) buttonStates[`${m[1]}:${m[2]}`] = { bg: bgDecl[1].trim(), fg: fgDecl ? fgDecl[1].trim() : null }
}
for (const state of ['hover', 'active']) {
  if (!buttonStates[`primary:${state}`]) throw new Error(`Button.svelte: .primary:${state} background not found`)
  if (!buttonStates[`destructive:${state}`]) throw new Error(`Button.svelte: .destructive:${state} background not found`)
}

// Nav rail badges (NavRail.svelte): text on the tint, and the solid outline
// against the rail it sits on (non-text, 3:1). The paused grey was the weak one.
for (const role of ['danger', 'paused']) {
  pairs.push([`--sig-${role}`, `--sig-${role}-bg`, TEXT, `nav ${role} badge text on its fill`])
  pairs.push([`--sig-${role}`, '--bg-base', UI, `nav ${role} badge outline vs rail (non-text)`])
}
// Stale status chips (ShellStatus.svelte): secondary text on the bar, dashed edge.
pairs.push(['--fg-secondary', '--bg-base', TEXT, 'stale status chip and note text on the ticker'])

let failures = 0
const rows = []
for (const [name, vars] of Object.entries(themes)) {
  const merged = { ...themes.dark, ...(name === 'dark' ? {} : vars), ...derived }
  const statePairs = []
  for (const state of ['hover', 'active']) {
    statePairs.push(['--on-accent', buttonStates[`primary:${state}`].bg, TEXT, `primary button text on ${state} background`])
    const d = buttonStates[`destructive:${state}`]
    statePairs.push([d.fg ?? '--sig-danger', d.bg, TEXT, `destructive button text on ${state} background`])
  }
  // Each state must visibly step from the last (rest -> hover -> active).
  for (const [variant, restBg] of [['primary', '--accent'], ['destructive', '--sig-danger-bg']]) {
    const steps = [restBg, buttonStates[`${variant}:hover`].bg, buttonStates[`${variant}:active`].bg].map(e => resolve(merged, e))
    for (let i = 1; i < steps.length; i++) {
      const dl = Math.abs(hslL(steps[i]) - hslL(steps[i - 1]))
      const min = variant === 'primary' ? 6 : 4
      if (dl < min) {
        rows.push({ name, fg: variant, bg: `step ${i}`, min, what: `${variant} state lightness step (HSL L points)`, r: dl, ok: false, err: `step ${dl.toFixed(1)} < ${min}` })
        failures++
      }
    }
  }
  for (const [fg, bg, min, what] of [...pairs, ...statePairs]) {
    let fgV
    let bgV
    try {
      fgV = resolve(merged, fg)
      bgV = resolve(merged, bg)
    } catch (e) {
      // Tokens introduced later in the spec may not exist yet; report, don't hide.
      rows.push({ name, fg, bg, min, what, r: NaN, ok: false, err: e.message })
      failures++
      continue
    }
    const r = ratio(fgV, bgV)
    const ok = r >= min
    if (!ok) failures++
    rows.push({ name, fg, bg, min, what, r, ok })
  }
}

const quiet = process.argv.includes('--quiet')
for (const row of rows) {
  if (quiet && row.ok) continue
  const tag = row.ok ? 'PASS' : 'FAIL'
  const val = Number.isNaN(row.r) ? row.err : row.r.toFixed(2) + ':1'
  console.log(`${tag}  ${row.name.padEnd(5)}  ${row.fg} on ${row.bg}  ${val}  (min ${row.min})  ${row.what}`)
}
console.log(`\n${rows.length - failures}/${rows.length} pairs pass, ${failures} fail`)
process.exit(failures ? 1 : 0)
