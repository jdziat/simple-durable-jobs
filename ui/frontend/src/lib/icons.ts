// Navigation icons (dashboard, jobs, queue, calendar, workflow) were drawn with Gemini 3.1 Pro on a 24 grid:
// outline only, 1.75 stroke, round caps and joins, 3px safe margin, 2px corners. Draw them in a 24 viewBox.
export const icons = {
  dashboard: 'M5 3h6c1.1 0 2 0.9 2 2v4c0 1.1 -0.9 2 -2 2H5C3.9 11 3 10.1 3 9V5C3 3.9 3.9 3 5 3ZM17 3h2c1.1 0 2 0.9 2 2v4c0 1.1 -0.9 2 -2 2h-2c-1.1 0 -2 -0.9 -2 -2V5c0 -1.1 0.9 -2 2 -2ZM5 13h2c1.1 0 2 0.9 2 2v4c0 1.1 -0.9 2 -2 2H5c-1.1 0 -2 -0.9 -2 -2v-4c0 -1.1 0.9 -2 2 -2ZM13 13h6c1.1 0 2 0.9 2 2v4c0 1.1 -0.9 2 -2 2h-6c-1.1 0 -2 -0.9 -2 -2v-4c0 -1.1 0.9 -2 2 -2Z',
  jobs: 'M6 3H18A2 2 0 0 1 20 5V19A2 2 0 0 1 18 21H6A2 2 0 0 1 4 19V5A2 2 0 0 1 6 3ZM8 8H16M8 12H16M8 16H13',
  queue: 'M5 3H17A2 2 0 0 1 17 7H5A2 2 0 0 1 5 3ZM5 10H19A2 2 0 0 1 19 14H5A2 2 0 0 1 5 10ZM5 17H13A2 2 0 0 1 13 21H5A2 2 0 0 1 5 17Z',
  schedule: 'M12 3a9 9 0 1 0 0 18 9 9 0 0 0 0-18Zm0 4v5l3 2',
  calendar: 'M5 5h14c1.1 0 2 0.9 2 2v12c0 1.1 -0.9 2 -2 2H5c-1.1 0 -2 -0.9 -2 -2V7c0 -1.1 0.9 -2 2 -2ZM8 3v4M16 3v4M3 10h18M15 15.5c0 1.66 -1.34 3 -3 3s-3 -1.34 -3 -3s1.34 -3 3 -3s3 1.34 3 3ZM12 13.5v2h1.5',
  workflow: 'M5 9H7A2 2 0 0 1 9 11V13A2 2 0 0 1 7 15H5A2 2 0 0 1 3 13V11A2 2 0 0 1 5 9ZM17 3H19A2 2 0 0 1 21 5V7A2 2 0 0 1 19 9H17A2 2 0 0 1 15 7V5A2 2 0 0 1 17 3ZM17 15H19A2 2 0 0 1 21 17V19A2 2 0 0 1 19 21H17A2 2 0 0 1 15 19V17A2 2 0 0 1 17 15ZM15 6H12V18H15M12 12H9',
  retry: 'M21 12a8 8 0 1 1-2.34-5.66L21 8M21 3v5h-5',
  pause: 'M8 5h4v18H8V5Zm8 0h4v18h-4V5Z',
  resume: 'M7 5v18l15-9L7 5Z',
  cancel: 'M6 6l18 18M24 6 6 24',
  delete: 'M7 7h18M10 7V5h12v2M11 11v14h11V11M15 14v7M19 14v7',
  purge: 'M5 8h22M9 8l2 18h12l2-18M13 4h8l1 4M12 14h12M14 18h8',
  copy: 'M9 9h14v14H9V9Zm-4 8H3V3h14v2M7 5h10v2',
  sun: 'M12 5V2m0 22v-3M5.64 5.64 3.51 3.51m16.98 16.98-2.13-2.13M5 12H2m22 0h-3M5.64 18.36l-2.13 2.13M20.49 3.51l-2.13 2.13M12 8a4 4 0 1 0 0 8 4 4 0 0 0 0-8Z',
  moon: 'M21 14.5A8.5 8.5 0 0 1 10.5 4a7 7 0 1 0 10.5 10.5Z',
  chevron: 'm9 6 6 6-6 6',
  dot: 'M12 8a4 4 0 1 0 0.01 0Z',
  search: 'M11 5a6 6 0 1 0 0 12 6 6 0 0 0 0-12Zm4.5 10.5L21 21',
  command: 'M9 8a3 3 0 1 0-3 3h3V8Zm0 3v6a3 3 0 1 1-3-3h3Zm6-3v3h3a3 3 0 1 0-3-3Zm0 3v3h3a3 3 0 1 1-3 3v-6ZM9 11h6v6H9v-6Z',
  alert: 'M12 4 2.5 20h19L12 4Zm0 6v4m0 3h.01',
  rows: 'M4 6h16M4 12h16M4 18h16',
  check: 'm5 12.5 4.5 4.5L19 7.5',
} as const

export type IconName = keyof typeof icons
