import { Code, ConnectError } from '@connectrpc/connect'
import { jobsClient } from '../client'
import { POLL_INTERVAL_MS } from '../statusStrip'
import { bindLiveTo, createLiveConnection, type LiveEvent } from './liveConnection.svelte'
import type { Resource } from './resource.svelte'

/** The one WatchEvents connection for this tab. */
export const liveEvents = createLiveConnection({
  watch: (signal) => jobsClient.watchEvents({}, { signal }),
  isRejection: (e) => {
    const code = ConnectError.from(e).code
    return code === Code.ResourceExhausted || code === Code.Unimplemented || code === Code.PermissionDenied || code === Code.Unauthenticated
  },
})

/** Poll interval for a route resource: the 5s poll, relaxed to a safety net while the stream is live. */
export function routePollMs(): number {
  return liveEvents.pollIntervalMs(POLL_INTERVAL_MS)
}

/** True while the reader has frozen live updates. */
export function liveFrozen(): boolean {
  return liveEvents.paused
}

/**
 * Refresh `resource` (coalesced) when a matching event arrives, and on resync.
 * Returns the unsubscribe; call it from the route's onMount cleanup.
 */
export function bindLive(resource: Pick<Resource<unknown>, 'schedule'>, match: (event: LiveEvent) => boolean = () => true, delayMs = 250): () => void {
  return bindLiveTo(liveEvents, resource, match, delayMs)
}

export const isJobEvent = (e: LiveEvent): boolean => e.type.startsWith('job.')
export const isJobOrQueueEvent = (e: LiveEvent): boolean => e.type.startsWith('job.') || e.type.startsWith('queue.')
