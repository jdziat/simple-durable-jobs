// Turns a job payload (args, result, a checkpoint, an error) into something the page
// can show without freezing it, and without misquoting it. Pure: no DOM, no Svelte.
//
// Two texts, never confused:
//   `text`  what is DISPLAYED: valid JSON is re-indented for reading.
//   `copy`  what Copy gives: the ORIGINAL decoded string, byte for byte.
// Re-indenting goes through JSON.parse, which can change a document's meaning
// (12345678901234567890 becomes 12345678901234567000, 1e999 becomes null, a repeated
// key collapses). When it does, `notice` says so; Copy is unaffected.
//
// A payload can be megabytes. The page shows a short preview, then expands in
// windows of lines (see nextWindowEnd) up to a hard cap, and Copy/Download always
// take the whole thing. Everything is rendered as text, never as HTML.

export interface PayloadLimits {
  /** Characters shown while collapsed. */
  previewChars: number
  /** Lines shown while collapsed. */
  previewLines: number
}

export const JSON_LIMITS: PayloadLimits = { previewChars: 1200, previewLines: 14 }
export const TEXT_LIMITS: PayloadLimits = { previewChars: 700, previewLines: 8 }

/** Above this many bytes we do not parse and re-indent: showing it verbatim is cheaper and exact. */
export const PRETTY_MAX_BYTES = 2_000_000

/** One expand step renders at most this many lines ... */
export const WINDOW_LINES = 1000
/** ... or this many characters, whichever comes first (a single huge line must not be rendered whole). */
export const WINDOW_CHARS = 100_000
/** The page never renders more than this many lines or characters in total, however many steps are taken. */
export const HARD_LINES = 10_000
export const HARD_CHARS = 500_000

export const REFORMATTED_NOTICE = 'Shown re-formatted; copy gives the original.'

export interface PayloadView {
  /** 'binary' = the bytes are not valid UTF-8, so there is no text to show. */
  kind: 'empty' | 'json' | 'text' | 'binary'
  /** What is displayed (JSON re-indented). Empty for binary. */
  text: string
  /** The original decoded string. Empty for binary. */
  raw: string
  /** What Copy / Download give: `raw`, or base64 of the bytes for a binary payload. A function: base64 of 2 MB is made when asked for, not on every render. */
  copy: () => string
  /** Names the copy button's contents: 'original' or 'base64'. */
  copyKind: 'original' | 'base64'
  bytes: number
  lines: number
  /** What is shown while collapsed. */
  preview: string
  /** More text exists than the preview shows. */
  hasMore: boolean
  /** A short note the block shows above the text, or ''. */
  notice: string
}

export function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(bytes < 10 * 1024 ? 1 : 0)} KB`
  return `${(bytes / (1024 * 1024)).toFixed(1)} MB`
}

function countLines(text: string): number {
  if (text === '') return 0
  let n = 1
  for (let i = text.indexOf('\n'); i !== -1; i = text.indexOf('\n', i + 1)) n++
  return n
}

function firstLines(text: string, maxChars: number, maxLines: number): string {
  let end = Math.min(text.length, maxChars)
  let seen = 0
  for (let i = text.indexOf('\n'); i !== -1 && i < end; i = text.indexOf('\n', i + 1)) {
    seen++
    if (seen >= maxLines) {
      end = i
      break
    }
  }
  return text.slice(0, end)
}

/**
 * Where the next window of `text` ends, starting at `from`: up to `lines` more lines or `chars`
 * more characters, never past `max`. A window ends at the END of a line (on its newline, which is
 * not shown), so the rendered text has exactly the lines it claims. `from` is 0 or such an end.
 */
export function nextWindowEnd(text: string, from: number, lines = WINDOW_LINES, chars = WINDOW_CHARS, max = text.length): number {
  const limit = Math.min(max, text.length, from + chars)
  let end = from > 0 && text[from] === '\n' ? from + 1 : from
  let seen = 0
  while (end < limit) {
    const nl = text.indexOf('\n', end)
    if (nl === -1 || nl >= limit) return limit
    seen++
    if (seen >= lines) return nl
    end = nl + 1
  }
  return Math.min(end, limit)
}

/** Largest end offset the page may render: exactly HARD_LINES lines, or HARD_CHARS characters. */
export function hardEnd(text: string): number {
  const limit = Math.min(text.length, HARD_CHARS)
  let end = 0
  for (let n = 0; n < HARD_LINES; n++) {
    const nl = text.indexOf('\n', end)
    if (nl === -1 || nl >= limit) return limit
    if (n === HARD_LINES - 1) return nl
    end = nl + 1
  }
  return limit
}

// ---- what JSON.parse would change -----------------------------------------

/** Significant digits of a numeric literal ("0.0120" -> "12", "1.5e3" -> "15"), for comparing precision. */
function significant(token: string): string {
  const mantissa = token.replace(/^[-+]/, '').split(/[eE]/)[0].replace('.', '')
  return mantissa.replace(/^0+/, '').replace(/0+$/, '')
}

/** True when parsing the literal into a JS number loses digits or the value itself. */
function losesPrecision(token: string): boolean {
  const n = Number(token)
  if (!Number.isFinite(n)) return true
  const digits = significant(token)
  if (digits.length <= 15) return false
  return significant(JSON.stringify(n)) !== digits
}

/**
 * Scans valid JSON text for the two things JSON.parse + stringify silently changes:
 * a number it cannot hold exactly, and an object key that appears twice (the later
 * one wins and the first disappears). Runs only on text that already parsed.
 */
export function reformatLoses(raw: string): { precision: boolean; duplicateKeys: boolean } {
  let precision = false
  let duplicateKeys = false
  const stack: (Set<string> | null)[] = []
  const n = raw.length
  let i = 0
  while (i < n && !(precision && duplicateKeys)) {
    const c = raw[i]
    if (c === '"') {
      let j = i + 1
      while (j < n && raw[j] !== '"') j += raw[j] === '\\' ? 2 : 1
      let k = j + 1
      while (k < n && (raw[k] === ' ' || raw[k] === '\n' || raw[k] === '\r' || raw[k] === '\t')) k++
      const top = stack[stack.length - 1]
      if (raw[k] === ':' && top) {
        let key = raw.slice(i + 1, j)
        if (key.includes('\\')) {
          try {
            key = JSON.parse(raw.slice(i, j + 1)) as string
          } catch {
            // keep the raw spelling
          }
        }
        if (top.has(key)) duplicateKeys = true
        else top.add(key)
      }
      i = j + 1
    } else if (c === '{') {
      stack.push(new Set())
      i++
    } else if (c === '[') {
      stack.push(null)
      i++
    } else if (c === '}' || c === ']') {
      stack.pop()
      i++
    } else if (c === '-' || (c >= '0' && c <= '9')) {
      let j = i + 1
      while (j < n && /[0-9.eE+-]/.test(raw[j])) j++
      if (!precision && losesPrecision(raw.slice(i, j))) precision = true
      i = j
    } else {
      i++
    }
  }
  return { precision, duplicateKeys }
}

function describeLoss(loss: { precision: boolean; duplicateKeys: boolean }): string {
  if (!loss.precision && !loss.duplicateKeys) return ''
  const what = [loss.precision ? 'some numbers are rounded' : '', loss.duplicateKeys ? 'a repeated key is collapsed' : ''].filter(Boolean).join(' and ')
  return `${REFORMATTED_NOTICE.slice(0, -1)} (${what}).`
}

export function toBase64(bytes: Uint8Array): string {
  let binary = ''
  const step = 0x8000
  for (let i = 0; i < bytes.length; i += step) binary += String.fromCharCode(...bytes.subarray(i, i + step))
  return btoa(binary)
}

function hexPreview(bytes: Uint8Array, max = 48): string {
  const head = Array.from(bytes.subarray(0, max), (b) => b.toString(16).padStart(2, '0')).join(' ')
  return bytes.length > max ? `${head} …` : head
}

function empty(): PayloadView {
  return { kind: 'empty', text: '', raw: '', copy: () => '', copyKind: 'original', bytes: 0, lines: 0, preview: '', hasMore: false, notice: '' }
}

/**
 * `json: true` re-indents valid JSON for display (and falls back to the verbatim text
 * when it is not JSON); `json: false` keeps the text as it is (errors, stack traces).
 */
export function preparePayload(
  input: Uint8Array | string | null | undefined,
  options: { json?: boolean; limits?: PayloadLimits } = {},
): PayloadView {
  const json = options.json ?? true
  const limits = options.limits ?? (json ? JSON_LIMITS : TEXT_LIMITS)

  let raw: string
  let bytes: number
  if (typeof input === 'string') {
    if (input === '') return empty()
    raw = input
    bytes = new TextEncoder().encode(input).length
  } else if (input && input.length > 0) {
    bytes = input.length
    try {
      raw = new TextDecoder('utf-8', { fatal: true }).decode(input)
    } catch {
      // Not text. Showing U+FFFD-riddled text as if it were the payload would misquote it.
      return {
        kind: 'binary',
        text: '',
        raw: '',
        copy: () => toBase64(input),
        copyKind: 'base64',
        bytes,
        lines: 1,
        preview: hexPreview(input),
        hasMore: false,
        notice: `Not valid UTF-8 (${bytes} bytes). Copy gives base64.`,
      }
    }
    if (raw === '') return empty()
  } else {
    return empty()
  }

  let text = raw
  let kind: 'json' | 'text' = 'text'
  let notice = ''
  if (json && bytes <= PRETTY_MAX_BYTES) {
    try {
      text = JSON.stringify(JSON.parse(raw), null, 2)
      kind = 'json'
      notice = describeLoss(reformatLoses(raw))
    } catch {
      text = raw
    }
  }

  const preview = firstLines(text, limits.previewChars, limits.previewLines)
  return {
    kind,
    text,
    raw,
    copy: () => raw,
    copyKind: 'original',
    bytes,
    lines: countLines(text),
    preview,
    hasMore: preview.length < text.length,
    notice,
  }
}

/** One line for a collapsed header: the first non-empty line, trimmed to `max` characters. */
export function headline(text: string, max = 160): string {
  const line = text.split('\n').find((l) => l.trim() !== '') ?? ''
  const trimmed = line.trim()
  return trimmed.length <= max ? trimmed : `${trimmed.slice(0, max - 1)}…`
}

function sameBytes(a: Uint8Array, b: Uint8Array): boolean {
  if (a === b) return true
  if (a.length !== b.length) return false
  for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false
  return true
}

/**
 * preparePayload with a one-entry memo per call site. A job that is polled every 3s returns the
 * same args as a NEW Uint8Array each time; decoding, parsing and re-indenting 2 MB on every poll
 * is wasted work. Same bytes (compared, which is far cheaper than parsing) give the same view.
 */
export function createPayloadMemo(options: { json?: boolean; limits?: PayloadLimits } = {}) {
  let last: { input: Uint8Array | string | null | undefined; view: PayloadView } | null = null
  return (input: Uint8Array | string | null | undefined): PayloadView => {
    if (last) {
      const prev = last.input
      const same =
        prev === input ||
        (typeof prev !== 'string' && typeof input !== 'string' && !!prev && !!input && sameBytes(prev, input)) ||
        (!prev && !input)
      if (same) return last.view
    }
    // Keep our own copy of bytes: the caller's array may be reused.
    const kept = input instanceof Uint8Array ? input.slice() : input
    const view = preparePayload(kept, options)
    last = { input: kept, view }
    return view
  }
}
