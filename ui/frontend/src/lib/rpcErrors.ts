import { Code, ConnectError } from '@connectrpc/connect'

/** True when an RPC failed because the thing asked for does not exist. */
export function isNotFound(e: unknown): boolean {
  return e instanceof ConnectError && e.code === Code.NotFound
}
