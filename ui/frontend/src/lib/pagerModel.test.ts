import { describe, expect, test } from 'vitest'
import { clampPage, entryHint, pageAnnouncement, pageCount, pageMoves, parsePageEntry, rangeOf, rangeText } from './pagerModel'

describe('pageCount', () => {
  test('an empty list still has one page; a full page is one page; one more item is two', () => {
    expect(pageCount(0)).toBe(1)
    expect(pageCount(1)).toBe(1)
    expect(pageCount(20)).toBe(1)
    expect(pageCount(21)).toBe(2)
    expect(pageCount(133)).toBe(7)
  })

  test('a huge total does not overflow or lose precision', () => {
    expect(pageCount(Number.MAX_SAFE_INTEGER)).toBe(Math.ceil(Number.MAX_SAFE_INTEGER / 20))
    expect(pageCount(1_000_000_000)).toBe(50_000_000)
  })

  test('nonsense totals fall back to one page', () => {
    expect(pageCount(-5)).toBe(1)
    expect(pageCount(Number.NaN)).toBe(1)
    expect(pageCount(Infinity)).toBe(1)
  })

  test('honours another page size', () => {
    expect(pageCount(101, 50)).toBe(3)
  })
})

describe('clampPage', () => {
  test('keeps a page that exists', () => {
    expect(clampPage(3, 7)).toBe(3)
    expect(clampPage(1, 1)).toBe(1)
  })

  test('a page past the end (the list shrank) lands on the last page', () => {
    expect(clampPage(9, 7)).toBe(7)
    expect(clampPage(5, 1)).toBe(1)
    expect(clampPage(100_000, 3)).toBe(3)
  })

  test('zero, negative and non-numbers land on the first page', () => {
    expect(clampPage(0, 7)).toBe(1)
    expect(clampPage(-4, 7)).toBe(1)
    expect(clampPage(Number.NaN, 7)).toBe(1)
    expect(clampPage(-Infinity, 7)).toBe(1)
  })

  test('a fraction is cut to the page it is on; infinity is not a page, so it is page 1', () => {
    expect(clampPage(2.9, 7)).toBe(2)
    expect(clampPage(Infinity, 7)).toBe(1)
  })

  test('zero or nonsense pages still give page 1', () => {
    expect(clampPage(3, 0)).toBe(1)
    expect(clampPage(3, Number.NaN)).toBe(1)
  })
})

describe('rangeOf and rangeText', () => {
  test('first, middle and last (short) page', () => {
    expect(rangeOf(133, 1)).toEqual({ start: 1, end: 20 })
    expect(rangeOf(133, 2)).toEqual({ start: 21, end: 40 })
    expect(rangeOf(133, 7)).toEqual({ start: 121, end: 133 })
  })

  test('an empty list is 0-0, a single item is 1-1', () => {
    expect(rangeOf(0, 1)).toEqual({ start: 0, end: 0 })
    expect(rangeOf(1, 1)).toEqual({ start: 1, end: 1 })
  })

  test('a page past the end never reads as a range beyond the total', () => {
    const r = rangeOf(45, 9)
    expect(r.start).toBeLessThanOrEqual(45)
    expect(r.end).toBe(45)
  })

  test('the words', () => {
    expect(rangeText(133, 2)).toBe('Showing 21-40 of 133')
    expect(rangeText(1, 1)).toBe('Showing 1-1 of 1')
  })
})

describe('pageMoves', () => {
  test('on page 1 of many nothing goes back', () => {
    expect(pageMoves(1, 7)).toEqual({ first: false, prev: false, next: true, last: true })
  })

  test('in the middle everything goes', () => {
    expect(pageMoves(4, 7)).toEqual({ first: true, prev: true, next: true, last: true })
  })

  test('on the last page nothing goes forward', () => {
    expect(pageMoves(7, 7)).toEqual({ first: true, prev: true, next: false, last: false })
  })

  test('one page: nothing moves', () => {
    expect(pageMoves(1, 1)).toEqual({ first: false, prev: false, next: false, last: false })
  })

  test('a page past the end (the list just shrank) can still go back, never forward', () => {
    const m = pageMoves(9, 3)
    expect(m.next).toBe(false)
    expect(m.prev).toBe(true)
  })
})

describe('parsePageEntry', () => {
  test('a whole number in range is a page', () => {
    expect(parsePageEntry('3', 7)).toEqual({ ok: true, page: 3 })
    expect(parsePageEntry('1', 1)).toEqual({ ok: true, page: 1 })
    expect(parsePageEntry('7', 7)).toEqual({ ok: true, page: 7 })
  })

  test('surrounding spaces are fine', () => {
    expect(parsePageEntry('  7 ', 7)).toEqual({ ok: true, page: 7 })
    expect(parsePageEntry('\t2\n', 7)).toEqual({ ok: true, page: 2 })
  })

  test('leading zeros are still the same whole number', () => {
    expect(parsePageEntry('007', 7)).toEqual({ ok: true, page: 7 })
  })

  test.each([
    ['7.5', 'a fraction'],
    ['-1', 'a negative'],
    ['+3', 'a sign'],
    ['1e2', 'an exponent'],
    ['0x10', 'hex'],
    ['', 'empty'],
    ['   ', 'blank'],
    ['abc', 'a word'],
    ['3 4', 'two numbers'],
    ['NaN', 'NaN'],
    ['Infinity', 'infinity'],
    ['٣', 'a non-ASCII digit'],
  ])('%j (%s) is not a page', (text) => {
    expect(parsePageEntry(text, 100)).toEqual({ ok: false })
  })

  test('zero and one past the end are not pages', () => {
    expect(parsePageEntry('0', 7)).toEqual({ ok: false })
    expect(parsePageEntry('8', 7)).toEqual({ ok: false })
  })

  test('a huge number is rejected, not rounded into a page', () => {
    expect(parsePageEntry('99999999999999999999999', 7)).toEqual({ ok: false })
    expect(parsePageEntry(String(Number.MAX_SAFE_INTEGER), 7)).toEqual({ ok: false })
  })

  test('with no pages to speak of, only 1 is a page', () => {
    expect(parsePageEntry('1', 0)).toEqual({ ok: true, page: 1 })
    expect(parsePageEntry('2', 0)).toEqual({ ok: false })
  })
})

describe('the words around an entry', () => {
  test('the hint names the range', () => {
    expect(entryHint(7)).toBe('Enter 1 to 7')
    expect(entryHint(0)).toBe('Enter 1 to 1')
  })

  test('the announcement', () => {
    expect(pageAnnouncement(3, 7)).toBe('Page 3 of 7')
  })
})
