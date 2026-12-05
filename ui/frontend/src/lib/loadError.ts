// A failed list load in words a person can act on. The resource keeps the raw message
// ("[internal] boom"); the page shows the summary and tucks the raw text under Details.

export interface FriendlyError {
  summary: string
  /** The message as received, for the collapsed Details. */
  detail: string
}

/** What a failed load was loading, so one table serves the list, a job and a workflow. */
export interface Noun {
  loading: string
  see: string
  /** invalid_argument: on a list it is a filter, on a detail page it is the id. */
  rejected: string
}

export const JOBS: Noun = { loading: 'loading jobs', see: 'see these jobs', rejected: 'The server rejected this filter. Clear a filter and try again.' }
export const JOB: Noun = { loading: 'loading this job', see: 'see this job', rejected: 'The server did not accept this job id.' }
export const WORKFLOW: Noun = { loading: 'loading this workflow', see: 'see this workflow', rejected: 'The server did not accept this workflow id.' }

export const DASHBOARD: Noun = { loading: 'loading the dashboard', see: 'see the dashboard', rejected: 'The server did not accept this request.' }
export const QUEUES: Noun = { loading: 'loading queues', see: 'see queues', rejected: 'The server did not accept this request.' }
export const SCHEDULES: Noun = { loading: 'loading schedules', see: 'see schedules', rejected: 'The server did not accept this request.' }
export const WORKFLOWS: Noun = { loading: 'loading workflows', see: 'see workflows', rejected: 'The server did not accept this filter. Clear it and try again.' }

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

function forNoun(text: string, noun: Noun): string {
  return noun === JOBS ? text : text.replace('loading jobs', noun.loading).replace('see these jobs', noun.see).replace(JOBS.rejected, noun.rejected)
}

export function friendlyError(raw: string | null | undefined, noun: Noun = JOBS): FriendlyError {
  const detail = (raw ?? '').trim()
  const code = /^\[([a-z_]+)\]/.exec(detail)?.[1]
  if (code && BY_CODE[code]) return { summary: forNoun(BY_CODE[code], noun), detail }
  if (/failed to fetch|networkerror|load failed|network request failed/i.test(detail)) {
    return { summary: 'Cannot reach the server. Check the connection.', detail }
  }
  return { summary: forNoun('Something went wrong while loading jobs.', noun), detail }
}

/** "[unavailable] blip" -> "blip": a person never sees the RPC code. */
export function stripCode(message: string | null | undefined): string {
  return (message ?? '').replace(/^\s*\[[a-z_]+\]\s*/i, '').trim()
}

/**
 * The summary as ONE short sentence for a page whose heading already says what failed
 * ("Couldn't load this job" + "The server hit an error."), not "...while loading this job" twice.
 */
export function failureLine(raw: string | null | undefined, noun: Noun = JOBS): string {
  return friendlyError(raw, noun).summary.replace(/\s+while loading [^.]*\./, '.')
}
