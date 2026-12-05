import { afterEach, describe, expect, test, vi } from 'vitest'
import { formatTitle, jobTitle, loadFailedTitle, notFoundTitle, setDocumentTitle, shortId, titleForPath } from './pageTitle'

describe('pageTitle', () => {
  afterEach(() => vi.unstubAllGlobals())

  test('route titles name the page and the app', () => {
    expect(titleForPath('/')).toBe('Dashboard · Durable Jobs')
    expect(titleForPath('/jobs')).toBe('Jobs · Durable Jobs')
    expect(titleForPath('/queues')).toBe('Queues · Durable Jobs')
    expect(titleForPath('/scheduled')).toBe('Scheduled · Durable Jobs')
    expect(titleForPath('/workflows')).toBe('Workflows · Durable Jobs')
  })

  test('unknown paths fall back to the dashboard like the router', () => {
    expect(titleForPath('/nope')).toBe('Dashboard · Durable Jobs')
  })

  test('detail routes carry a short id', () => {
    expect(titleForPath('/jobs/0123456789abcdef')).toBe('Job 01234567 · Durable Jobs')
    expect(titleForPath('/workflows/abcdefghijkl')).toBe('Workflow abcdefgh · Durable Jobs')
    expect(shortId('abc')).toBe('abc')
  })

  test('a malformed escape in the id falls back to the raw id instead of throwing', () => {
    expect(titleForPath('/jobs/%E0%A4%A')).toBe('Job %E0%A4%A · Durable Jobs')
    expect(titleForPath('/jobs/%')).toBe('Job % · Durable Jobs')
    expect(titleForPath('/workflows/%zz')).toBe('Workflow %zz · Durable Jobs')
  })

  test('a loaded job adds type and status, most specific first', () => {
    expect(jobTitle('0123456789abcdef', 'GenerateReport', 'failed')).toBe('Job 01234567 · GenerateReport · failed · Durable Jobs')
    expect(jobTitle('0123456789abcdef')).toBe('Job 01234567 · Durable Jobs')
  })

  test('unavailable states say Not found', () => {
    expect(notFoundTitle()).toBe('Not found · Durable Jobs')
  })

  test('formatTitle skips empty parts', () => {
    expect(formatTitle('', null, undefined, false, 'Jobs')).toBe('Jobs · Durable Jobs')
  })

  test('setDocumentTitle writes document.title and tolerates no document', () => {
    const fake = { title: 'old' }
    vi.stubGlobal('document', fake)
    setDocumentTitle('new')
    expect(fake.title).toBe('new')
    vi.stubGlobal('document', undefined)
    expect(() => setDocumentTitle('x')).not.toThrow()
  })

  test('a list whose first load failed says what, in the tab', () => {
    expect(loadFailedTitle('queues')).toBe("Couldn't load queues · Durable Jobs")
    expect(loadFailedTitle('the dashboard')).toBe("Couldn't load the dashboard · Durable Jobs")
  })
})
