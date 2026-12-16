import { describe, expect, test, vi } from 'vitest'
import {
  createPayloadMemo, formatBytes, hardEnd, headline, HARD_CHARS, HARD_LINES, JSON_LIMITS, WINDOW_CHARS, nextWindowEnd, preparePayload, PRETTY_MAX_BYTES,
  reformatLoses, REFORMATTED_NOTICE, toBase64, WINDOW_LINES,
} from './payload'

const enc = (s: string) => new TextEncoder().encode(s)

describe('preparePayload: display', () => {
  test('nothing in, nothing shown', () => {
    for (const v of [undefined, null, '', new Uint8Array()]) {
      expect(preparePayload(v)).toMatchObject({ kind: 'empty', text: '', hasMore: false, bytes: 0, notice: '' })
    }
  })

  test('valid JSON is re-indented for display and small payloads show in full', () => {
    const p = preparePayload(enc('{"a":1,"b":[1,2]}'))
    expect(p.kind).toBe('json')
    expect(p.text).toBe('{\n  "a": 1,\n  "b": [\n    1,\n    2\n  ]\n}')
    expect(p.hasMore).toBe(false)
    expect(p.preview).toBe(p.text)
    expect(p.notice).toBe('')
  })

  test('text that is not JSON is kept verbatim', () => {
    expect(preparePayload(enc('not json {'))).toMatchObject({ kind: 'text', text: 'not json {' })
  })

  test('json:false never reindents (an error that happens to be JSON stays as sent)', () => {
    expect(preparePayload('{"a":1}', { json: false }).text).toBe('{"a":1}')
  })

  test('a long payload previews a few lines', () => {
    const big = JSON.stringify({ rows: Array.from({ length: 500 }, (_, i) => ({ i })) })
    const p = preparePayload(enc(big))
    expect(p.hasMore).toBe(true)
    expect(p.preview.split('\n').length).toBeLessThanOrEqual(JSON_LIMITS.previewLines)
    expect(p.preview.length).toBeLessThanOrEqual(JSON_LIMITS.previewChars)
  })

  test('above the parse ceiling the text is shown verbatim, not re-indented', () => {
    const p = preparePayload(enc(`{"a":"${'y'.repeat(PRETTY_MAX_BYTES + 10)}"}`))
    expect(p.kind).toBe('text')
    expect(p.text.startsWith('{"a":"y')).toBe(true)
  })

  test('markup in a payload stays text (it is rendered by interpolation, never as HTML)', () => {
    expect(preparePayload(enc('{"x":"<img src=x onerror=alert(1)>"}')).text).toContain('<img src=x onerror=alert(1)>')
  })

  test('byte count is bytes, not characters', () => {
    expect(preparePayload('héllo', { json: false }).bytes).toBe(6)
  })
})

describe('preparePayload: Copy is the original, not the re-serialised text (C1)', () => {
  test('a number JSON.parse cannot hold survives in the copy, and the display says it was rounded', () => {
    const raw = '{"id":12345678901234567890}'
    const p = preparePayload(enc(raw))
    expect(p.copy()).toBe(raw)
    expect(p.copy()).toContain('12345678901234567890')
    // The display is what JSON.parse gave: the loss is real, so the block says so.
    expect(p.text).toContain('12345678901234567000')
    expect(p.notice).toContain(REFORMATTED_NOTICE.slice(0, -1))
    expect(p.notice).toContain('numbers are rounded')
  })

  test('1e999 is not silently turned into null in the copy', () => {
    const raw = '{"x":1e999}'
    const p = preparePayload(enc(raw))
    expect(p.copy()).toBe(raw)
    expect(p.notice).toContain('numbers are rounded')
  })

  test('a repeated key is collapsed in the display, kept in the copy, and flagged', () => {
    const raw = '{"a":1,"a":2}'
    const p = preparePayload(enc(raw))
    expect(p.copy()).toBe(raw)
    expect(p.text).not.toContain('1')
    expect(p.notice).toContain('repeated key')
  })

  test('formatting alone (whitespace, key order, 1.0) is not a material change and raises no notice', () => {
    for (const raw of ['{"a":1.0,"b":[ 1 , 2 ],"c":"x"}', '{"big":1234567890123456,"small":0.1}', '{"a":{"x":1},"b":{"x":2}}']) {
      const p = preparePayload(enc(raw))
      expect(p.copy()).toBe(raw)
      expect(p.notice, raw).toBe('')
    }
  })

  test('the same key in two different objects is not a duplicate', () => {
    expect(preparePayload(enc('[{"k":1},{"k":2}]')).notice).toBe('')
  })

  test('escaped spellings of one key are the same key', () => {
    expect(preparePayload(enc('{"a":1,"\\u0061":2}')).notice).toContain('repeated key')
  })

  test('a byte that is not valid UTF-8 gets its own state; copy is base64 of the exact bytes', () => {
    const bytes = new Uint8Array([0x7b, 0x22, 0x61, 0x22, 0x3a, 0x22, 0xff, 0x22, 0x7d])
    const p = preparePayload(bytes)
    expect(p.kind).toBe('binary')
    expect(p.text).toBe('')
    expect(p.notice).toBe('Not valid UTF-8 (9 bytes). Copy gives base64.')
    expect(p.copyKind).toBe('base64')
    expect(p.copy()).toBe(toBase64(bytes))
    expect(atob(p.copy()).charCodeAt(6)).toBe(0xff)
    expect(p.preview).toContain('ff')
    expect(p.text).not.toContain('�')
  })

  test('valid UTF-8 (multi-byte included) is not mistaken for binary', () => {
    const p = preparePayload(enc('{"name":"héllo 日本"}'))
    expect(p.kind).toBe('json')
    expect(p.copyKind).toBe('original')
  })

  test('text copies verbatim too', () => {
    expect(preparePayload('line1\n  line2', { json: false }).copy()).toBe('line1\n  line2')
  })
})

describe('reformatLoses', () => {
  test('flags only what JSON.parse changes', () => {
    expect(reformatLoses('{"a":12345678901234567890}')).toEqual({ precision: true, duplicateKeys: false })
    expect(reformatLoses('[1e999]')).toEqual({ precision: true, duplicateKeys: false })
    expect(reformatLoses('{"a":0.1234567890123456789}')).toEqual({ precision: true, duplicateKeys: false })
    expect(reformatLoses('{"a":1,"b":{"a":2}}')).toEqual({ precision: false, duplicateKeys: false })
    expect(reformatLoses('{"a":1,"a":1}')).toEqual({ precision: false, duplicateKeys: true })
  })

  test('digits inside a string are not numbers', () => {
    expect(reformatLoses('{"a":"12345678901234567890"}')).toEqual({ precision: false, duplicateKeys: false })
  })

  test('a quoted colon inside a string value is not a key', () => {
    expect(reformatLoses('{"a":"x\\":","b":"x\\":"}')).toEqual({ precision: false, duplicateKeys: false })
  })
})

describe('windows: show-all never renders the whole payload (D11, F3)', () => {
  const lines = (n: number) => Array.from({ length: n }, (_, i) => `line ${i}`).join('\n')
  const count = (text: string, end: number) => text.slice(0, end).split('\n').length

  test('one step is exactly WINDOW_LINES lines, ending at the end of a line', () => {
    const text = lines(120_000)
    const end = nextWindowEnd(text, 0)
    expect(count(text, end)).toBe(WINDOW_LINES)
    expect(text[end]).toBe('\n')
    expect(end).toBeLessThan(text.length / 50)
  })

  test('steps add exactly one window each and stop at the end of the text', () => {
    const text = lines(3500)
    const a = nextWindowEnd(text, 0)
    const b = nextWindowEnd(text, a)
    const c = nextWindowEnd(text, b)
    expect([count(text, a), count(text, b), count(text, c)]).toEqual([1000, 2000, 3000])
    expect(nextWindowEnd(text, c)).toBe(text.length)
    expect(count(text, nextWindowEnd(text, c))).toBe(3500)
    expect(nextWindowEnd(text, text.length)).toBe(text.length)
  })

  test('a single enormous line is cut by characters, not rendered whole', () => {
    const text = 'x'.repeat(1_000_000)
    expect(nextWindowEnd(text, 0)).toBe(100_000)
    expect(nextWindowEnd(text, 100_000)).toBe(200_000)
  })

  test('the max argument is a hard stop: a step never overshoots it', () => {
    const text = lines(5000)
    const cap = hardEnd(lines(1500))
    expect(nextWindowEnd(text, nextWindowEnd(text, 0), WINDOW_LINES, WINDOW_CHARS, cap)).toBeLessThanOrEqual(cap)
  })

  test('the hard cap is exactly HARD_LINES lines, however many steps are taken', () => {
    const text = lines(120_000)
    const cap = hardEnd(text)
    expect(count(text, cap)).toBe(HARD_LINES)
    let end = 0
    for (let i = 0; i < 40; i++) end = nextWindowEnd(text, end, WINDOW_LINES, WINDOW_CHARS, cap)
    expect(end).toBe(cap)
    expect(cap).toBeLessThanOrEqual(HARD_CHARS)
    expect(hardEnd('x'.repeat(2_000_000))).toBe(HARD_CHARS)
    expect(hardEnd('short')).toBe(5)
  })
})

describe('copy and base64 are made when asked for, not on every render (F2)', () => {
  test('a binary payload does not encode its base64 until copy() is called', () => {
    const big = new Uint8Array(2_000_000).fill(0xff)
    const spy = vi.spyOn(globalThis, 'btoa')
    const p = preparePayload(big)
    expect(spy).not.toHaveBeenCalled()
    expect(p.copy().length).toBeGreaterThan(2_000_000)
    expect(spy).toHaveBeenCalled()
    spy.mockRestore()
  })
})

describe('createPayloadMemo: a 3s poll does not re-parse an unchanged payload (F2)', () => {
  const big = () => enc(JSON.stringify({ items: Array.from({ length: 5000 }, (_, i) => ({ id: i })) }))

  test('the same bytes in a NEW array give the same view object', () => {
    const memo = createPayloadMemo()
    const first = memo(big())
    expect(memo(big())).toBe(first)
  })

  test('different content, or a different length, is recomputed', () => {
    const memo = createPayloadMemo()
    const first = memo(enc('{"a":1}'))
    const second = memo(enc('{"a":2}'))
    expect(second).not.toBe(first)
    expect(second.text).toContain('2')
    expect(memo(enc('{"a":22}'))).not.toBe(second)
  })

  test('the work really is skipped: JSON.parse runs once for repeated identical input', () => {
    const memo = createPayloadMemo()
    const spy = vi.spyOn(JSON, 'parse')
    memo(big())
    const afterFirst = spy.mock.calls.length
    for (let i = 0; i < 5; i++) memo(big())
    expect(spy.mock.calls.length).toBe(afterFirst)
    spy.mockRestore()
  })

  test('empty stays empty and strings compare by value', () => {
    const memo = createPayloadMemo({ json: false })
    expect(memo(undefined).kind).toBe('empty')
    expect(memo(null)).toBe(memo(undefined))
    const a = memo('boom')
    expect(memo('boom')).toBe(a)
    expect(memo('bang')).not.toBe(a)
  })

  test("the caller reusing and mutating its array does not poison the memo", () => {
    const memo = createPayloadMemo()
    const arr = enc('{"a":1}')
    const first = memo(arr)
    arr[5] = 0x39
    expect(memo(arr)).not.toBe(first)
  })
})

describe('formatBytes and headline', () => {
  test.each([[12, '12 B'], [2048, '2.0 KB'], [150_000, '146 KB'], [1_500_000, '1.4 MB']])('%s', (n, text) => expect(formatBytes(n)).toBe(text))

  test('headline is the first non-empty line, trimmed and bounded', () => {
    expect(headline('\n\n  panic: boom \n  at x')).toBe('panic: boom')
    expect(headline('a'.repeat(300), 20)).toHaveLength(20)
    expect(headline('')).toBe('')
  })
})
