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
    const response = await route.fetch()
    const body = await response.json()
    mutate(body.result ?? body, request)
    const headers = { ...response.headers(), 'content-type': 'application/json' }
    delete headers['content-length']
    await route.fulfill({ status: response.status(), headers, body: JSON.stringify(body) })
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
