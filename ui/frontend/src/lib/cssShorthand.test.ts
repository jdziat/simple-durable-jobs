import { readdirSync, readFileSync, statSync } from 'node:fs'
import { join } from 'node:path'
import { describe, expect, test } from 'vitest'

// A shorthand declared AFTER its longhands in the same rule silently discards them (the FrozenNotice Resume
// button carried `border-top: 0; ... border-radius: 0;` above `border: ...; border-radius: ...;`: dead lines that
// read as if they did something). This scans every component's <style> for the pattern.

const SRC = join(__dirname, '..')

function files(dir: string): string[] {
  return readdirSync(dir).flatMap((name) => {
    const path = join(dir, name)
    if (statSync(path).isDirectory()) return name === 'gen' ? [] : files(path)
    return name.endsWith('.svelte') || name.endsWith('.css') ? [path] : []
  })
}

const FAMILIES: Array<[string, RegExp]> = [
  ['border', /^border-(top|right|bottom|left|width|style|color)$/],
  ['border-radius', /^border-(top|bottom)-(left|right)-radius$/],
  ['padding', /^padding-(top|right|bottom|left|block|inline)$/],
  ['margin', /^margin-(top|right|bottom|left|block|inline)$/],
  ['outline', /^outline-(width|style|color)$/],
]

/** Every declaration list ({ ... } with no nested braces) in a stylesheet, in order. */
export function declarationBlocks(css: string): Array<{ selector: string; props: string[] }> {
  const out: Array<{ selector: string; props: string[] }> = []
  const stripped = css.replace(/\/\*[\s\S]*?\*\//g, '')
  const re = /([^{}]+)\{([^{}]*)\}/g
  let m: RegExpExecArray | null
  while ((m = re.exec(stripped))) {
    const props = m[2].split(';').map((d) => d.split(':')[0].trim()).filter(Boolean)
    out.push({ selector: m[1].trim().split('\n').pop()!.trim(), props })
  }
  return out
}

export function deadLonghands(css: string): string[] {
  const bad: string[] = []
  for (const { selector, props } of declarationBlocks(css)) {
    for (const [shorthand, longhand] of FAMILIES) {
      const at = props.lastIndexOf(shorthand)
      if (at < 0) continue
      for (let i = 0; i < at; i++) if (longhand.test(props[i])) bad.push(`${selector}: ${props[i]} is overridden by the later ${shorthand}`)
    }
  }
  return bad
}

describe('no longhand is declared above the shorthand that overrides it', () => {
  test('the detector finds the pattern it exists for', () => {
    expect(deadLonghands('.a { border-top: 0; border-radius: 0; border: 1px solid red; border-radius: 4px; }')).toEqual([
      '.a: border-top is overridden by the later border',
    ])
    expect(deadLonghands('.a { border-top-left-radius: 0; border-radius: 4px; }')).toHaveLength(1)
  })

  test('a longhand AFTER its shorthand is the normal, working form', () => {
    expect(deadLonghands('.a { border: 1px solid red; border-left: 0; padding: 4px; padding-top: 0; }')).toEqual([])
  })

  test('every component stylesheet is clean', () => {
    const all = files(SRC).flatMap((file) => {
      const text = readFileSync(file, 'utf8')
      const css = file.endsWith('.css') ? text : (text.match(/<style[^>]*>([\s\S]*?)<\/style>/g) ?? []).join('\n')
      return deadLonghands(css).map((line) => `${file.replace(SRC, 'src')}: ${line}`)
    })
    expect(all).toEqual([])
  })
})
