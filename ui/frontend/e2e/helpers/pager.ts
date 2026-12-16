import type { Locator, Page } from '@playwright/test'

// The pager is rendered twice per paged list (above and below it), so a bare `.pagination` or
// getByRole('button', { name: 'Next' }) matches two elements. Scope to one instance by its landmark name.

export type PagerPosition = 'top' | 'bottom'

export const pager = (page: Page, position: PagerPosition): Locator =>
  page.getByRole('navigation', { name: `Pagination, ${position}` })

export const pageBox = (page: Page, position: PagerPosition): Locator =>
  pager(page, position).getByRole('textbox', { name: 'Go to page' })
