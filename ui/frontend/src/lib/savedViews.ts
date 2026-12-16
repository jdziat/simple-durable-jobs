// Saved Jobs views: named filter sets in localStorage. Every storage touch is
// wrapped: a private window, blocked site data or a full quota must leave the
// menu working with the built-in views only.

export interface JobsView {
  id: string
  name: string
  /** Serialized filter query (no page), e.g. "status=pending&until=10m". */
  query: string
  builtin?: boolean
}

export const BUILTIN_VIEWS: readonly JobsView[] = [
  { id: 'builtin:attention', name: 'Needs attention', query: 'status=attention', builtin: true },
  { id: 'builtin:stuck', name: 'Stuck pending >10m', query: 'status=pending&until=10m', builtin: true },
  { id: 'builtin:running', name: 'Running', query: 'status=running', builtin: true },
]

export const VIEWS_KEY = 'sdj.jobs.views.v1'
const MAX_VIEWS = 20
const MAX_NAME = 40

type StorageLike = Pick<Storage, 'getItem' | 'setItem'>

function defaultStorage(): StorageLike | null {
  try {
    return globalThis.localStorage ?? null
  } catch {
    return null
  }
}

function valid(value: unknown): value is JobsView {
  if (!value || typeof value !== 'object') return false
  const v = value as Record<string, unknown>
  return typeof v.id === 'string' && typeof v.name === 'string' && typeof v.query === 'string' && v.name.length > 0
}

export function loadViews(storage: StorageLike | null = defaultStorage()): JobsView[] {
  try {
    const raw = storage?.getItem(VIEWS_KEY)
    if (!raw) return []
    const parsed: unknown = JSON.parse(raw)
    if (!Array.isArray(parsed)) return []
    return parsed.filter(valid).slice(0, MAX_VIEWS).map((v) => ({ id: v.id, name: v.name.slice(0, MAX_NAME), query: v.query }))
  } catch {
    return []
  }
}

function persist(views: JobsView[], storage: StorageLike | null): boolean {
  try {
    if (!storage) return false
    storage.setItem(VIEWS_KEY, JSON.stringify(views))
    return true
  } catch {
    return false
  }
}

/** Saves under `name` (replacing a view of the same name). Returns the new list and whether it was stored. */
export function saveView(
  views: JobsView[],
  name: string,
  query: string,
  storage: StorageLike | null = defaultStorage(),
): { views: JobsView[]; stored: boolean } {
  const clean = name.trim().slice(0, MAX_NAME)
  if (!clean) return { views, stored: false }
  const existing = views.find((v) => v.name.toLowerCase() === clean.toLowerCase())
  const next = existing
    ? views.map((v) => (v === existing ? { ...v, query } : v))
    : [...views, { id: `v${Date.now().toString(36)}${Math.random().toString(36).slice(2, 6)}`, name: clean, query }].slice(-MAX_VIEWS)
  return { views: next, stored: persist(next, storage) }
}

export function removeView(views: JobsView[], id: string, storage: StorageLike | null = defaultStorage()): JobsView[] {
  const next = views.filter((v) => v.id !== id)
  persist(next, storage)
  return next
}
