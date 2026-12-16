import { Code, ConnectError } from '@connectrpc/connect'

/** True when an RPC failed because the thing asked for does not exist. */
export function isNotFound(e: unknown): boolean {
  return e instanceof ConnectError && e.code === Code.NotFound
}

/**
 * True when the server refused the id itself ("not a valid uuid"). Such an id can never
 * name a job, so a detail page treats it as "not found" rather than a failure worth retrying.
 */
export function isInvalidArgument(e: unknown): boolean {
  return e instanceof ConnectError && e.code === Code.InvalidArgument
}

/** A detail page's terminal "there is nothing at this id" answer. */
export function isMissing(e: unknown): boolean {
  return isNotFound(e) || isInvalidArgument(e)
}
