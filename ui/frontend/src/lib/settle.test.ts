import { readFileSync } from 'node:fs'
import { describe, expect, test } from 'vitest'
import { HOT_STATS_SETTLE_MS } from './statusStrip'

// The settle refresh only helps if it lands after the server's stats cache has
// expired. Read the Go constant itself so a TTL bump cannot silently outrun it.
describe('HOT_STATS_SETTLE_MS', () => {
  // If this fails, the Go constant changed: update the regex below or the settle constant in statusStrip.ts.
  test('is longer than the server hot-stats cache TTL it documents', () => {
    const src = readFileSync(new URL('../../../../pkg/storage/hot_stats_cache.go', import.meta.url), 'utf8')
    const match = /defaultHotStatsCacheTTL\s*=\s*(\d+)\s*\*\s*time\.(Second|Millisecond)/.exec(src)
    expect(match, 'defaultHotStatsCacheTTL not found in pkg/storage/hot_stats_cache.go').not.toBeNull()
    const ttlMs = Number(match![1]) * (match![2] === 'Second' ? 1000 : 1)
    expect(ttlMs).toBeGreaterThan(0)
    expect(HOT_STATS_SETTLE_MS).toBeGreaterThan(ttlMs)
  })
})
