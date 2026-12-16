import { existsSync, readFileSync } from 'node:fs'
import { join } from 'node:path'
import { describe, expect, test } from 'vitest'

// Repo-level guards for the things around the UI that drift silently: the one-sentence heartbeat note in AGENTS.md,
// the E2E job's timeout, and the docs screenshots (every one present, 1440 wide, content-height, and used by the page).

const ROOT = join(__dirname, '..', '..', '..', '..')
const read = (path: string) => readFileSync(join(ROOT, path), 'utf8')

describe('AGENTS.md', () => {
  test('says the WatchEvents heartbeat exactly once', () => {
    const lines = read('AGENTS.md').split('\n').filter((l) => /watchevents/i.test(l) && /heartbeat/i.test(l))
    expect(lines).toHaveLength(1)
    expect(read('AGENTS.md').match(/type="heartbeat"/g) ?? []).toHaveLength(1)
  })
})

describe('.github/workflows/ci.yml', () => {
  test('the test-e2e job has its own timeout (a hung browser must not hold the release gate for the 6h default)', () => {
    const text = read('.github/workflows/ci.yml')
    const start = text.indexOf('\n  test-e2e:')
    expect(start).toBeGreaterThan(0)
    // the job ends at the next two-space-indented key
    const rest = text.slice(start + 1)
    const next = rest.slice(1).search(/\n {2}[a-z][\w-]*:\n/)
    const job = next === -1 ? rest : rest.slice(0, next + 1)
    expect(job).toMatch(/\n {4}timeout-minutes: 30\b/)
  })
})

const PAGES = ['dashboard', 'jobs', 'job-detail', 'workflow', 'queues', 'scheduled', 'workflows']
const png = (path: string) => {
  const b = readFileSync(path)
  expect(b.subarray(1, 4).toString()).toBe('PNG')
  return { width: b.readUInt32BE(16), height: b.readUInt32BE(20) }
}

describe('docs screenshots', () => {
  const dir = join(ROOT, 'docs', 'static', 'images', 'dashboard')
  for (const page of PAGES) {
    for (const theme of ['dark', 'light']) {
      test(`${page}-${theme}.png exists, is 1440 wide and at least as tall as its content (not a 900px crop)`, () => {
        const file = join(dir, `${page}-${theme}.png`)
        expect(existsSync(file), file).toBe(true)
        const { width, height } = png(file)
        expect(width).toBe(1440)
        expect(height).toBeGreaterThanOrEqual(600)
        // the pages that carry a chart, a timeline or a long list are taller than a single screen
        if (['dashboard', 'job-detail', 'workflows'].includes(page)) expect(height).toBeGreaterThan(900)
      })
    }
  }

  test('the embedded-ui page shows the job detail (with its waterfall), queues and scheduled shots, in both themes', () => {
    const doc = read('docs/content/docs/embedded-ui.md')
    for (const page of ['dashboard', 'jobs', 'job-detail', 'workflow', 'queues', 'scheduled', 'workflows']) {
      for (const theme of ['dark', 'light']) expect(doc, `${page}-${theme}`).toContain(`images/dashboard/${page}-${theme}.png`)
    }
  })
})
