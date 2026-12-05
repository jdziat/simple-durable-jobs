// A failed list load in words a person can act on. The resource keeps the raw message
// ("[internal] boom"); the page shows the summary and tucks the raw text under Details.

export interface FriendlyError {
  summary: string
  /** The message as received, for the collapsed Details. */
  detail: string
}

const BY_CODE: Record<string, string> = {
  internal: 'The server hit an error while loading jobs.',
  unavailable: 'The server is unavailable right now.',
  deadline_exceeded: 'The server took too long to answer.',
  unauthenticated: 'You are not signed in.',
  permission_denied: 'You are not allowed to see these jobs.',
  resource_exhausted: 'The server is busy. Try again in a moment.',
  invalid_argument: 'The server rejected this filter. Clear a filter and try again.',
  unimplemented: 'This server does not support that query.',
  not_found: 'The server could not find what was asked for.',
  canceled: 'The request was cancelled.',
  unknown: 'Something went wrong while loading jobs.',
}

export function friendlyError(raw: string | null | undefined): FriendlyError {
  const detail = (raw ?? '').trim()
  const code = /^\[([a-z_]+)\]/.exec(detail)?.[1]
  if (code && BY_CODE[code]) return { summary: BY_CODE[code], detail }
  if (/failed to fetch|networkerror|load failed|network request failed/i.test(detail)) {
    return { summary: 'Cannot reach the server. Check the connection.', detail }
  }
  return { summary: 'Something went wrong while loading jobs.', detail }
}
