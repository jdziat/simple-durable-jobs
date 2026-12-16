/**
 * Toast a failure once per transition into that message, not on every failed
 * poll. A different message toasts again; a recovery (null) re-arms it.
 */
export function createErrorNotifier(push: (message: string) => void) {
  let last: string | null = null
  return (message: string | null) => {
    if (message && message !== last) push(message)
    last = message
  }
}
