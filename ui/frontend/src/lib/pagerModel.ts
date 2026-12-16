// The page arithmetic behind the shared Pager (components/Pager.svelte). Pure: no DOM, no Svelte.
// Jobs and Workflows both page by 20; the rules for "which pages exist", "what did the reader type"
// and "what range is on screen" live here once so the two lists cannot drift.

export const DEFAULT_PAGE_SIZE = 20

/** How many pages hold `total` items. Never below 1: an empty list still has a first page. */
export function pageCount(total: number, size = DEFAULT_PAGE_SIZE): number {
  if (!Number.isFinite(total) || total <= 0) return 1
  return Math.max(1, Math.ceil(total / size))
}

/** Forces `page` into 1..pages. A non-finite or fractional page falls back to the nearest page that exists. */
export function clampPage(page: number, pages: number): number {
  const last = Math.max(1, Math.floor(Number.isFinite(pages) ? pages : 1))
  if (!Number.isFinite(page)) return 1
  return Math.min(Math.max(1, Math.trunc(page)), last)
}

/** The 1-based item numbers on `page` ("21-40"). An empty list is 0-0. */
export function rangeOf(total: number, page: number, size = DEFAULT_PAGE_SIZE): { start: number; end: number } {
  return { start: total === 0 ? 0 : Math.min((page - 1) * size + 1, total), end: Math.min(page * size, total) }
}

/** "Showing 21-40 of 133". */
export function rangeText(total: number, page: number, size = DEFAULT_PAGE_SIZE): string {
  const { start, end } = rangeOf(total, page, size)
  return `Showing ${start}-${end} of ${total}`
}

/** Which of the four moves exist from `page`. */
export function pageMoves(page: number, pages: number): { first: boolean; prev: boolean; next: boolean; last: boolean } {
  const here = clampPage(page, pages)
  const last = Math.max(1, Math.floor(pages))
  return { first: here > 1, prev: here > 1, next: here < last, last: here < last }
}

export type PageEntry = { ok: true; page: number } | { ok: false }

/**
 * What the reader typed into "Go to page". Only whole numbers count: surrounding spaces are fine
 * ("  7 "), but "7.5", "-1", "+3", "1e2", "0x10", "" and words are not pages. A whole number outside
 * 1..pages is not a page either; the pager says the range instead of guessing which edge was meant.
 */
export function parsePageEntry(text: string, pages: number): PageEntry {
  const trimmed = text.trim()
  if (!/^\d{1,15}$/.test(trimmed)) return { ok: false }
  const n = Number(trimmed)
  if (n < 1 || n > Math.max(1, Math.floor(pages))) return { ok: false }
  return { ok: true, page: n }
}

/** The hint under a rejected entry. */
export function entryHint(pages: number): string {
  return `Enter 1 to ${Math.max(1, Math.floor(pages))}`
}

/** The polite announcement for a page change. */
export function pageAnnouncement(page: number, pages: number): string {
  return `Page ${page} of ${pages}`
}
