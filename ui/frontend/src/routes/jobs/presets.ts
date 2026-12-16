// The quick-view presets on the Jobs page, and which one (if any) the current filter IS. One list, so the preset
// row and the active-filter chips can never disagree about it: a chip that repeats a pressed preset is noise.

import { emptyFilter, serializeJobsQuery, type JobsFilter } from '../../lib/jobsQuery'

export type PresetId = 'attention' | 'stuck' | 'running' | 'all'

export const PRESET_FILTERS: { id: PresetId; label: string; filter: JobsFilter }[] = [
  { id: 'attention', label: 'Needs attention', filter: { ...emptyFilter(), status: 'attention' } },
  { id: 'stuck', label: 'Stuck pending', filter: { ...emptyFilter(), status: 'pending', until: '10m' } },
  { id: 'running', label: 'Running', filter: { ...emptyFilter(), status: 'running' } },
  { id: 'all', label: 'All', filter: { ...emptyFilter(), all: true } },
]

const key = (filter: JobsFilter) => serializeJobsQuery(filter, { page: false })

/** The preset the filter is exactly equal to (page and sort aside), else null. A bare list counts as All. */
export function activePreset(filter: JobsFilter): PresetId | null {
  const current = key(filter)
  const hit = PRESET_FILTERS.find((p) => key(p.filter) === current)
  if (hit) return hit.id
  return current === '' ? 'all' : null
}
