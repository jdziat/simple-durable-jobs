// "Back to Jobs" without losing the filters the reader had.
//
// The Jobs list keeps its filters in the URL hash. A detail page can be reached
// from the list (history has the list entry right behind it: go back), or from a
// pasted link, a workflow, another job, a reload (history has no list to return to:
// open the list with the query last seen, kept in sessionStorage so a reload keeps
// it). Every storage touch is wrapped: blocked site data leaves a plain #/jobs.

export const LAST_LIST_KEY = 'sdj.jobs.lastList.v1'
export const LIST_HASH = '#/jobs'

type StorageLike = Pick<Storage, 'getItem' | 'setItem'>

function defaultStorage(): StorageLike | null {
  try {
    return globalThis.sessionStorage ?? null
  } catch {
    return null
  }
}

/** True for "#/jobs" and "#/jobs?..." (the list), false for "#/jobs/<id>" (a detail page). */
export function isListHash(hash: string): boolean {
  return hash === LIST_HASH || hash.startsWith(`${LIST_HASH}?`)
}

/** The hash part of a full URL, or '' when it has none. */
export function hashOf(url: string | undefined): string {
  if (!url) return ''
  const at = url.indexOf('#')
  return at < 0 ? '' : url.slice(at)
}

export interface BackNav {
  /** Call on every hashchange with the event's oldURL (undefined on first load). */
  note(oldUrl: string | undefined): void
  /** The list hash to return to: the one last seen, else a bare #/jobs. */
  listHash(): string
  /** True when the entry right behind this one in history is the Jobs list. */
  cameFromList(): boolean
}

export function createBackNav(storage: StorageLike | null = defaultStorage()): BackNav {
  let fromList = false

  function remember(hash: string) {
    try {
      storage?.setItem(LAST_LIST_KEY, hash)
    } catch {
      // Blocked or full storage: the list opens bare.
    }
  }

  return {
    note(oldUrl) {
      const old = hashOf(oldUrl)
      fromList = isListHash(old)
      if (fromList) remember(old)
    },
    listHash() {
      try {
        const stored = storage?.getItem(LAST_LIST_KEY)
        // A stored value is only ever one we wrote, but a hand-edited one must not become a route.
        if (stored && isListHash(stored)) return stored
      } catch {
        // fall through
      }
      return LIST_HASH
    },
    cameFromList() {
      return fromList
    },
  }
}

/** The page-wide instance, fed by App on every hashchange. */
export const backNav = createBackNav()

/** True for a plain left click that the browser would handle as "follow this link here". */
export function isPlainClick(event: Pick<MouseEvent, 'button' | 'metaKey' | 'ctrlKey' | 'shiftKey' | 'altKey' | 'defaultPrevented'>): boolean {
  return !event.defaultPrevented && event.button === 0 && !event.metaKey && !event.ctrlKey && !event.shiftKey && !event.altKey
}
