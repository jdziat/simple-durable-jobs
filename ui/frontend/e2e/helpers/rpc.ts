import type { Page } from '@playwright/test'

// Small helpers for the I4 specs: rewrite or fail one Connect RPC, and count calls.
// The client speaks Connect JSON, so a response is plain JSON (bytes are base64,
// timestamps RFC 3339). Rewriting starts from the real server answer, so every
// field the client needs is present.

export const SERVICE = '/jobs.v1.JobsService/'

export type Json = Record<string, any>

const isRpc = (method: string) => (url: string) => new URL(url).pathname === `${SERVICE}${method}`

/** Calls `mutate` on the real answer to `method`. Return false from `when` to leave a request alone. */
export async function rewriteRpc(
  page: Page,
  method: string,
  mutate: (message: Json, request: Json) => void,
  when: (request: Json) => boolean = () => true,
) {
  await page.route(isRpc(method), async (route) => {
    const request = (route.request().postDataJSON() ?? {}) as Json
    if (!when(request)) return route.continue()
    // Only the NETWORK read can lose the race with teardown: when the test ends, an in-flight poll's fetch (or reading
    // its body) fails with a "closed" / "disposed" error because nobody is left to read the answer. That one error, from
    // that one call, is swallowed (the page may still report open for a moment while the context closes). An error thrown
    // by the test's own `mutate`, or any other fetch failure, is a real failure and surfaces, whatever its text says.
    let body: Json
    let response: Awaited<ReturnType<typeof route.fetch>>
    try {
      response = await route.fetch()
      body = await response.json()
    } catch (error) {
      if (page.isClosed() || /has been closed|has been disposed/i.test(String(error))) return
      throw error
    }
    mutate(body.result ?? body, request)
    const headers = { ...response.headers(), 'content-type': 'application/json' }
    delete headers['content-length']
    try {
      await route.fulfill({ status: response.status(), headers, body: JSON.stringify(body) })
    } catch (error) {
      // Answering a request whose page is going away is the same teardown race.
      if (page.isClosed() || /has been closed|has been disposed/i.test(String(error))) return
      throw error
    }
  })
}

/** Answers `method` with a Connect error until `stop()` is called; then requests pass through again. */
export async function failRpc(page: Page, method: string, status: number, code: string, message = 'boom', when: (request: Json) => boolean = () => true) {
  let failing = true
  await page.route(isRpc(method), async (route) => {
    const request = (route.request().postDataJSON() ?? {}) as Json
    if (!failing || !when(request)) return route.continue()
    await route.fulfill({ status, contentType: 'application/json', body: JSON.stringify({ code, message }) })
  })
  return { stop: () => { failing = false } }
}

/** Counts requests to `method` from now on. */
export function countRpc(page: Page, method: string, when: (request: Json) => boolean = () => true) {
  let n = 0
  page.on('request', (r) => {
    if (new URL(r.url()).pathname !== `${SERVICE}${method}`) return
    if (when((r.postDataJSON() ?? {}) as Json)) n++
  })
  return { get count() { return n } }
}

/** Drop the live stream so every route falls back to its own poll (a running job: every 3s). */
export async function noLiveStream(page: Page) {
  await page.route(isRpc('WatchEvents'), (route) => route.abort())
}

export const b64 = (text: string) => Buffer.from(text, 'utf8').toString('base64')
