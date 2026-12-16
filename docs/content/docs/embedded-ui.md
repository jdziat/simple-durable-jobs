---
title: "Embedded Web UI"
weight: 4
---

The `ui` package provides a full-featured monitoring dashboard that embeds directly into your Go application. It serves a Svelte SPA frontend alongside a Connect-RPC API, giving you real-time visibility into job queues, execution history, and worker status without deploying a separate service.

{{< sdj-figure
  chrome="true"
  title="localhost:8080/jobs/"
  light="images/dashboard/dashboard-light.png"
  dark="images/dashboard/dashboard-dark.png"
  alt="The embedded dashboard: live Pending/Running/Completed/Failed counts, a throughput chart, and a per-queue table."
  caption="The dashboard overview. **Want to click around first?** Open the [interactive live demo]({{< relref \"live-demo\" >}})." >}}

## Setup

Import the `ui` package and mount the handler on any `http.ServeMux` or router.

{{< callout type="warning" >}}
**`ui.Handler` fails closed.** Without either [`ui.WithAuthorizer`](#withauthorizer)
or [`ui.WithInsecureAllowUnauthenticated`](#withinsecureallowunauthenticated),
*every* RPC returns `PermissionDenied`; the SPA shell loads and then shows
nothing, with no error on the server side to explain it. The quickstart below
uses the insecure opt-in and therefore binds explicitly to `127.0.0.1`; note
that a bare `:8080` would bind every interface and publish the whole dashboard,
mutating RPCs included. Anything reachable by other people needs a real
authorizer, not a loopback bind. See
[Dashboard Authorization]({{< relref "/docs/advanced/authorization" >}}).
{{< /callout >}}

```go
package main

import (
    "context"
    "log"
    "net/http"
    "time"

    jobs "github.com/jdziat/simple-durable-jobs/v4"
    "github.com/jdziat/simple-durable-jobs/v4/ui"
    "gorm.io/driver/sqlite"
    "gorm.io/gorm"
)

func main() {
    db, _ := gorm.Open(sqlite.Open("jobs.db?_journal_mode=WAL&_busy_timeout=5000&_txlock=immediate"), &gorm.Config{})
    storage := jobs.NewGormStorage(db)
    storage.Migrate(context.Background())
    queue := jobs.New(storage)

    // Register your job handlers
    queue.Register("example", func(ctx context.Context, args string) error {
        return nil
    })

    // Start worker
    ctx, cancel := context.WithCancel(context.Background())
    defer cancel()

    worker := jobs.NewWorker(queue)
    go worker.Start(ctx)

    // Mount the UI dashboard
    mux := http.NewServeMux()
    mux.Handle("/jobs/", http.StripPrefix("/jobs", ui.Handler(storage,
        ui.WithQueue(queue),
        ui.WithContext(ctx),
        // Keeps a week of stats instead of the 31-day default. The 30d (and
        // the tail of the 7d) throughput chart will render short as a result.
        ui.WithStatsRetention(7 * 24 * time.Hour),
        // REQUIRED: the handler fails closed. Safe only because this listener
        // is bound to 127.0.0.1 below. In production use ui.WithAuthorizer.
        ui.WithInsecureAllowUnauthenticated(),
        ui.WithMiddleware(func(next http.Handler) http.Handler {
            return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
                // Add authentication, logging, etc.
                next.ServeHTTP(w, r)
            })
        }),
    )))

    // 127.0.0.1, NOT ":8080". An empty host binds EVERY interface, which would
    // serve this unauthenticated dashboard — including the mutating RPCs like
    // CancelJob and PauseQueue — to anyone who can route to the host.
    log.Println("Dashboard available at http://127.0.0.1:8080/jobs/")
    log.Fatal(http.ListenAndServe("127.0.0.1:8080", mux))
}
```

### Mount path

`ui.Handler` works at any mount path. Its assets and its RPC calls are addressed relative to the document, so it does not need to be told the prefix:

```go
mux.Handle("/jobs/", http.StripPrefix("/jobs", ui.Handler(storage)))  // http://host/jobs/
mux.Handle("/", ui.Handler(storage))                                  // http://host/
```

One requirement: **the mount root must be reachable with a trailing slash** (`/jobs/`, not `/jobs`). `http.ServeMux` redirects the bare form automatically for the `"/jobs/"` pattern above; if you use a router that serves the shell at `/jobs` with no redirect, add one, or the browser resolves the relative asset URLs one directory too high.

Unknown extension-less paths under the mount redirect (302) to the mount root, with a **relative** `Location`. The app routes on the URL fragment (`/jobs/#/queues`), so the shell is only ever correct at the mount root itself. The redirect has to be relative because `http.StripPrefix` has already removed the prefix by the time the handler runs -- it cannot know what it is mounted under, and an absolute `/` would send the browser to *your* site root, outside the mount.

A reverse proxy that strips the prefix (`proxy_pass http://app/;`) pairs with a root mount; a proxy that preserves it pairs with the `StripPrefix` form above.

The `ui.Handler` function returns an `http.Handler` that serves both the Connect-RPC API and the embedded Svelte SPA frontend. It uses H2C (HTTP/2 over cleartext) internally to support Connect streaming without requiring TLS. If the frontend has not been built, a placeholder page is shown with instructions.

## Options

All options are passed to `ui.Handler` as variadic arguments. The full set is
`WithAuthorizer`, `WithInsecureAllowUnauthenticated`, `WithAllowedOrigins`,
`WithQueue`, `WithContext`, `WithStatsRetention`, `WithMiddleware`,
`WithoutH2C`, `WithMetadataRedaction` and `WithScheduleOverdueThreshold`.
(`WithInsecureAllowUnauthenticatedWrites` is a deprecated alias for
`WithInsecureAllowUnauthenticated`.)

### WithAuthorizer

```go
ui.WithAuthorizer(myAuthorizer) // myAuthorizer implements ui.Authorizer
```

Gates every RPC. The interceptor classifies the procedure into a `ui.Action`
(`ActionViewStats`, `ActionViewJobs`, `ActionCancelJob`, `ActionPauseQueue`, …)
and calls `Authorize(ctx, action)`; returning a non-nil error denies the call.
`ui.Handler` **fails closed**: with neither this option nor
`WithInsecureAllowUnauthenticated`, every RPC returns `PermissionDenied`. See
[Dashboard Authorization]({{< relref "/docs/advanced/authorization" >}}) for the
full action-to-RPC table and worked examples.

`WithMiddleware` does **not** satisfy the gate, HTTP middleware cannot grant
RPC access.

### WithInsecureAllowUnauthenticated

```go
ui.WithInsecureAllowUnauthenticated()
```

Permits every dashboard RPC (reads *and* mutations, including `CancelJob` and
`PauseQueue`) with no authorization at all. Local development and trusted
networks only.

### WithAllowedOrigins

```go
ui.WithAllowedOrigins("https://ops.example.com")
```

Adds origins that may issue *mutating* RPCs from a browser, on top of the
default same-origin rule. Requests with no `Origin` header (CLI and
server-to-server Connect clients) are unaffected.

### WithMetadataRedaction

```go
ui.WithMetadataRedaction(false)
```

Controls best-effort redaction of secret-looking job metadata values in
dashboard responses. **Enabled by default**; pass `false` to see raw values.

### WithScheduleOverdueThreshold

```go
ui.WithScheduleOverdueThreshold(5 * time.Minute)
```

Grace period before a scheduled job whose next run has passed is reported
overdue in the Scheduled Jobs view. The default is 1 minute
(`ui.DefaultScheduleOverdueThreshold`); a non-positive duration disables overdue
flagging entirely.

### WithQueue

```go
ui.WithQueue(queue)
```

Provides access to the queue instance. This enables two features:

- **Event streaming**: The `WatchEvents` RPC method subscribes to real-time job events through the queue's event bus.
- **Scheduled jobs view**: The `ListScheduledJobs` RPC method reads registered schedules from the queue.

Without this option, event streaming returns no events and the scheduled jobs list is empty.

### WithContext

```go
ui.WithContext(ctx)
```

Provides a lifecycle context for background goroutines, primarily the stats collector. When the context is cancelled, the stats collector flushes any pending counters (with a 5-second timeout) and exits gracefully.

If not provided, `context.Background()` is used and background goroutines run until the process exits.

### WithStatsRetention

```go
ui.WithStatsRetention(7 * 24 * time.Hour)
```

Controls how long historical stats rows are kept in the database. Older rows are pruned automatically during each flush cycle. The default is 31 days, which covers the dashboard's longest (30d) throughput window; lower it to reduce stats-table growth if you do not use the longer windows.

### WithMiddleware

```go
ui.WithMiddleware(func(next http.Handler) http.Handler {
    return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        // Check auth, set CORS headers, log requests, etc.
        next.ServeHTTP(w, r)
    })
})
```

Wraps the entire handler (both API and frontend) with middleware. This is the recommended place to add authentication, CORS, request logging, or any other cross-cutting HTTP concerns.

The middleware runs **inside** the H2C handler, so it is invoked for the initial request and for every HTTP/2 stream on an upgraded connection. This ordering is load-bearing for authentication: H2C hijacks the connection on an `Upgrade: h2c` request and then serves subsequent streams itself, so middleware applied *outside* it would be consulted only once, on the upgrade, and bypassed thereafter.

If you terminate HTTP/2 yourself (behind TLS, or via Go 1.24+'s `srv.Protocols.SetUnencryptedHTTP2(true)`), use [`ui.WithoutH2C()`](#withouth2c) to skip the built-in upgrade handler entirely.

### WithoutH2C

```go
ui.WithoutH2C()
```

Disables the built-in cleartext-HTTP/2 (h2c) upgrade wrapper.

The dashboard wraps its handler in h2c so Connect streaming works over plain HTTP. If you already terminate HTTP/2 yourself, behind TLS, or via Go 1.24+'s `srv.Protocols.SetUnencryptedHTTP2(true)`, the built-in wrapper is redundant, and disabling it means no connection is hijacked inside the library at all.

Middleware supplied via [`WithMiddleware`](#withmiddleware) runs on every request either way; this option governs who owns protocol negotiation, not authentication.

## Dashboard Features

The embedded Svelte SPA is built for the question an on-call engineer opens it with: *what is wrong right now, and what do I do about it?* Every number is live or says how old it is, and every figure is a link to the list behind it.

### Status strip and freshness

The bar across the top is present on every route. It shows the fleet's verdict as chips that link to the list that explains them: failed jobs, the lifetime failure rate, the age of the oldest claimable pending job, and a *No workers* chip when work is waiting and nobody is claiming it. When nothing is wrong it says **All clear**.

On a phone the bar is a single row: when more than one chip is active they collapse into one summary chip ("7 failed +2") that opens the list, and the **Live** control becomes a dot. The failure rate always says *lifetime*: it is `failed / (completed + failed + cancelled)` over the whole jobs table, not a recent window.

It never says *All clear* about data it cannot vouch for. If the last stats poll failed, or the data is older than three polls, the strip collapses to one **Stale** chip with its age, and the heartbeat beside the app name says `stale`. Before the first answer arrives it says `connecting`.

### Live updates and the heartbeat

The dashboard opens one `WatchEvents` stream per browser tab and uses events only as a hint to refresh the list that changed. A safety poll runs underneath, so a dropped event cannot leave a view wrong for long. The **Live** control in the bar names the state of that stream:

| Word | Meaning |
|------|---------|
| `Live` | The stream is open and the server has been heard from in the last 25 seconds. The server sends a `heartbeat` event on open and every 10 seconds, so an idle stream stays Live. |
| `Reconnecting` | The stream is being (re)opened; lists refresh every 5 seconds meanwhile. |
| `Polling 5s` | The stream is unavailable (an older server, a rejection, a proxy that buffers it); every list polls. |
| `Lists paused` | You froze the lists. |

A hidden tab releases its stream and reopens it, with a resync, when you return.

### Pause control and the frozen notice

Click **Live** to freeze the lists so you can read them. A **Frozen at HH:MM:SS** notice appears on every route, says that the status bar still updates, and has a **Resume** button. Pause is per page load: reloading the page always resumes (and says so once), so a reload can never leave a list silently frozen.

### Queue Overview

The home screen opens with a **verdict**: a state word (*All clear*, *Needs attention*, *Data is stale*) and five linked figures, in the order they matter: failed jobs, the oldest pending job, the fleet failure rate (lifetime), active workers and open work. Zeros step back in size and weight so a count that matters stands out.

**Open work** is pending + running + retrying + waiting jobs, so it adds up on sight to the census cells beside it. **Paused jobs** are parked on purpose and are counted separately, everywhere (the Dashboard census, the Queues table and its footer); a paused *queue* is a different thing and is badged `Queue paused`.

Under it are **Recent failures** (the five newest, each linking to its job), the status census grouped by what it means (needs attention, in flight, parked, done), a throughput chart, and **Top queues** by open work with a trend line per queue.

The failure rate everywhere in the UI is `failed / (completed + failed + cancelled)` over the lifetime of the jobs table, and says so in its tooltip; a per-queue rate shares the formula but not the denominator.

### Job Browser

A paginated, filterable table of jobs (cards at phone width). **The URL is the state**: every filter, the sort, the page and the saved view are written to the hash, so a list can be bookmarked, shared and reached with Back and Forward.

- **Needs attention** (the server's `failed`, which includes dead-lettered jobs), **Stuck pending**, **Running** and **All** are one row of presets; **Failed** and **Dead-lettered** are options of the status control. A bare `#/jobs` opens on *Needs attention* while anything has failed and says so in a dismissible note; `#/jobs?all=1` is the deliberate unfiltered view.
- **Search** (job ID and arguments), **Status** and **Queue** share the row with the presets. **More filters** opens the rest: **Type**, **Tenant**, a **time range** (15m, 1h, 24h, 7d or custom) and a **metadata** filter (`key:value`); the button counts how many of them are active and opens itself when one is.
- Age is coloured by an explicit rule, stated in the **Age** column header's tooltip: pending turns amber after 2 minutes and red after 10; running turns amber after 30 minutes and red after 6 hours. Finished jobs are neutral.

{{< sdj-figure
  chrome="true"
  light="images/dashboard/jobs-light.png"
  dark="images/dashboard/jobs-dark.png"
  alt="The Jobs view: preset filters, a filterable table of jobs with their status, queue, attempts, duration and age, and per-row actions."
  caption="The **Jobs** browser: presets, URL-backed filters, and one primary action per row with the rest in a menu." >}}

#### Bulk actions

Tick rows (Shift-click for a range) to open the bulk bar. **Select all N matching** is offered when N fits one call (1,000 jobs).

- **Retry** re-queues the selection. When the selection includes dead-lettered jobs, or covers a whole filter, it asks you to type `REQUEUE`: a retry replays the job from the beginning and clears its checkpoints.
- **Delete** asks you to type the count. **Running, waiting, retrying and paused jobs are excluded by default**; an explicit opt-in inside the confirmation includes them (their workers may still be mid-run). The server itself deletes by id and does not check status, so this guard lives in the UI and narrows, but cannot fully close, the window between selecting and confirming.
- The selection is cleared whenever the list changes, and skipped ids stay selected with their reasons.

#### Saved views

**Views** saves the current filter, sort and time range under a name. Views live in your browser's `localStorage` (they are per browser, not shared) and appear as a *Saved views* group in the menu.

#### Keyboard shortcuts

The Jobs list is keyboard-complete. Press **?** (or use **Shortcuts** in the page header) for the full list; the essentials are:

| Key | Action |
|-----|--------|
| `j` / `k` | Next / previous job |
| `Enter` | Open the focused job |
| `x` | Select or deselect the focused job |
| `Shift` + click | Select a range of jobs |
| `Esc` | Clear the selection |
| `/` | Focus search |
| `?` | Show the shortcut list |
| `Ctrl/Cmd + K` | Command palette (any page) |

On a job page, `c` copies the id and `Esc` goes back to the list you came from (with its filters).

### Job Detail

A failed job opens on **what went wrong**: the attempt, the cause (the first line in red, the rest collapsed), and a dead-letter strip when it was dead-lettered. Directly under it is the **same-type** pivot (*Failed SendEmail jobs (5)*, or plain words when there are no other failures: a count of zero is never a link). The order is the same at every width: error, pivot, then a lifecycle bar (wait and run time side by side, to scale), the metadata, related jobs (queue, parent, root, fan-out) with links, the arguments and result (large payloads render in a bounded window with *Show all*, *Download full* and a *Copy* that always copies the original), and every checkpoint recorded during workflow execution.

The actions are one bar in the header. **Retry** restarts the job from the beginning, and the line under the buttons says what that will do to *this* job (checkpoints are cleared, so steps with side effects run again). If a refresh fails after a good load, the page keeps the last good read and shows a **Stale** strip with the time of that read and a **Reload** button.

### Job Actions

- **Retry** a failed job (resets it to pending). The button is named *Retry* only for the job; reloading data is always called *Reload*.
- **Cancel** a running or waiting job, **Pause** and **Resume**.
- **Delete** a job (a confirmation says what is lost; a running job offers *Cancel the job first*).
- **Bulk retry** and **bulk delete** (see above).
- **Queues**: pause and resume a queue, **Retry failed (N)** for a whole queue, and purge a queue by status. Purge failed is the only red item, and only inside the open menu.

### Queues

One row per queue with open work, pending, running, **paused jobs**, failed, the queue's lifetime failure rate, the age of its oldest pending job and a **Mix** bar of its status composition (its **Key** sits in the column header). The row has one primary action (Pause or Resume) and a menu for everything that deletes or replays work. At phone width the table becomes stacked cards. A paused queue says `Queue paused` and `backlog growing` while it holds pending jobs.

{{< sdj-figure
  chrome="true"
  light="images/dashboard/queues-light.png"
  dark="images/dashboard/queues-dark.png"
  alt="The Queues table: open work, pending, running, paused jobs, failed, lifetime failure rate, oldest pending, a status mix bar and one Pause or Resume button per queue."
  caption="The **Queues** table: the parts add up to Open work, and one primary action per row." >}}

### Scheduled Jobs

When `WithQueue` is provided, the dashboard lists every registered schedule with its expression, queue, next run (a live countdown, `due now` at the boundary), last run, and a **health** badge with a shape as well as a colour (*On track*, *Overdue · N missed*, *Never fires*), and a **View jobs** link to the jobs of that type in that queue. The Last run column appears only when the API has a last run for at least one schedule (a schedule that has not fired says *never run*). There is no run-now: nothing in the API runs a schedule on demand. Filters and sort are in the URL.

{{< sdj-figure
  chrome="true"
  light="images/dashboard/scheduled-light.png"
  dark="images/dashboard/scheduled-dark.png"
  alt="The Scheduled view: each schedule with its cron expression in words, queue, next run, last run, a health badge and a View jobs link."
  caption="**Scheduled**: health at a glance, and a link to what each schedule enqueued." >}}

### Workflows

Fan-out/fan-in jobs get a dedicated list, **failing workflows first**, with each parent's strategy (`fail_fast`, `collect_all`, or `threshold`), a progress bar and an **Open failed job** link. A workflow's own page draws an honest timeline: bars are to scale, a running job is cut short with a slanted break and its real elapsed time printed beside it, and a job that never started sits in a *no start time* gutter instead of at its creation time. The timeline is a keyboard tree (arrows, Home/End, Enter to open a job, Space for details, Esc to close).

{{< sdj-figure
  chrome="true"
  light="images/dashboard/job-detail-light.png"
  dark="images/dashboard/job-detail-dark.png"
  alt="A failed job: the last error first, then its lifecycle, metadata, arguments and checkpoints, and the workflow timeline it belongs to."
  caption="A failed **job** inside a workflow: the cause first, one action bar, checkpoints, and the timeline." >}}

{{< sdj-figure
  chrome="true"
  light="images/dashboard/workflow-light.png"
  dark="images/dashboard/workflow-dark.png"
  alt="A workflow's timeline: the root job and its fan-out children drawn to scale, with status glyphs and a running job cut short by a break mark."
  caption="A **workflow** page: every job on one scale, with a shape as well as a colour for every status." >}}

{{< sdj-figure
  chrome="true"
  light="images/dashboard/workflows-light.png"
  dark="images/dashboard/workflows-dark.png"
  alt="The Workflows view: fan-out/fan-in parents with strategy badges, completed/failed progress bars, and status."
  caption="The **Workflows** view: failing workflows first, with progress and strategy at a glance." >}}

### Accessibility and themes

Dark and light themes share one set of colour roles; the default follows `prefers-color-scheme`. Status is never colour alone (every status has a shape and a word). Focus rings are at least 2px and 3:1, motion stops under `prefers-reduced-motion`, and the layout reflows to 320px with no horizontal page scroll. Every route has one `h1` and its own document title.

### Historical Charts

When the stats collector is active (requires `WithQueue` and a GORM-backed storage), the dashboard shows time-series charts of completed and failed jobs. The history can be viewed over four periods: `1h` (1 hour), `24h` (24 hours), `7d` (7 days), and `30d` (30 days). Each period spans its full window on a period-appropriate bucket width (1 minute, 30 minutes, 3 hours, 12 hours respectively), so the series stays bounded at roughly 48-60 points whichever period is selected. An unrecognised period string falls back to the `1h` window and its 1-minute buckets.

`30d` is the longest window, which is why the default `WithStatsRetention` is 31 days; set it lower and the 30d chart renders short.

### Real-Time Events

The dashboard uses server-streaming to display job events as they happen. Events include job started, completed, failed, retrying, paused, resumed, reclaimed (`job.reclaimed`, emitted when a stale lock is reclaimed by the reaper or an ownership audit), and queue/worker pause/resume notifications. Most events carry the full job record; the `job.reclaimed` event instead carries a job ID, worker ID, and reason (proto `Event` fields 5/6/7), where the reason is `stale_lock` (reaper) or `ownership_audit`. Events can be filtered by queue.

## Stats Collector

The stats collector is a background goroutine that captures throughput and queue-depth metrics for the dashboard's historical charts. It starts automatically when all of the following are true:

1. `WithQueue` is provided.
2. The underlying storage implements a GORM-backed interface (exposes a `DB() *gorm.DB` method).

### How It Works

The collector subscribes to the queue's event bus and listens for three event types:

- `JobCompleted` -- increments the completed counter for the job's queue.
- `JobFailed` -- increments the failed counter.
- `JobRetrying` -- increments the retried counter.

Counters are accumulated in memory per queue.

Every 1 minute, the collector performs three operations:

1. **Flush** -- writes the accumulated counters to the database as a `JobStat` row bucketed by the current minute. Counters are then reset to zero.
2. **Snapshot** -- queries pending and running job counts from storage and writes them as queue-depth data points.
3. **Prune** -- deletes stats rows older than the configured retention period.

On context cancellation (graceful shutdown), the collector flushes any remaining counters with a 5-second timeout before exiting.

### What the throughput series does and does not measure

The two series on the dashboard come from different places, and only one of them is fleet-wide.

**Queue depth is fleet-wide.** The snapshot counts pending and running jobs with a `GROUP BY` against the database, so it sees every worker's work regardless of which process produced it.

**Throughput is in-process only.** The completed/failed/retried counters are fed by `Queue.Events`, an in-memory bus: a queue only emits events for jobs *it* ran. Under the multi-process topology this guide recommends -- several worker processes against one database, one of them also serving the dashboard -- the throughput chart and the live event feed therefore reflect **only the process serving the dashboard**, and under-report the fleet by roughly the ratio of processes.

It can also under-report *within* that one process. Each subscriber gets a 100-event buffer and `Emit` **drops** rather than blocks when it is full, so a burst that outruns the collector is lost rather than queued. That is the right trade for an event bus -- a slow dashboard must never stall job execution -- but it means the chart is a sample, not a ledger.

This is a property of the event bus, not a bug in the collector. The *drop* half is at least observable: `Queue.DroppedEventCount()` returns a running total, so a process that wants to can tell whether its own feed lost events (the dashboard does not surface it today). The *multi-process* half is not observable from inside one process at all; a queue simply has no way to know what its peers ran. If you need fleet-wide throughput, read it from the OpenTelemetry metrics in `pkg/metrics` (see [Metrics]({{< relref "/docs/advanced/metrics" >}})), which every process exports to your collector. Treat the dashboard's throughput chart as a view of one process.

### Stats Model

Stats are stored in `JobStat` rows with the following fields:

| Field       | Type      | Description                          |
|-------------|-----------|--------------------------------------|
| Queue       | string    | Queue name                           |
| Timestamp   | time.Time | Minute-bucketed timestamp            |
| Pending     | int64     | Snapshot of pending jobs at this time |
| Running     | int64     | Snapshot of running jobs at this time |
| Completed   | int64     | Jobs completed during this minute    |
| Failed      | int64     | Jobs failed during this minute       |
| Retried     | int64     | Jobs retried during this minute      |

The `StatsStorage` interface defines the persistence layer:

```go
type StatsStorage interface {
    MigrateStats(ctx context.Context) error
    UpsertStatCounters(ctx context.Context, queue string, ts time.Time,
        completed, failed, retried int64) error
    SnapshotQueueDepth(ctx context.Context, queue string, ts time.Time,
        pending, running int64) error
    GetStatsHistory(ctx context.Context, queue string,
        since time.Time, until time.Time) ([]JobStat, error)
    PruneStats(ctx context.Context, before time.Time) (int64, error)
}
```

A GORM-backed implementation (`GormStatsStorage`) is provided and is automatically configured when the storage layer supports it.

## Connect-RPC API

The UI exposes a Connect-RPC service (`jobs.v1.JobsService`) with 19 methods. These can also be called programmatically from any Connect, gRPC, or gRPC-Web client.

**Mounting the handler exposes all 19**, including the terminal and fleet-wide mutations `CancelJob`, `PauseQueue` and `ResumeQueue`. Access is controlled by [`ui.WithAuthorizer`]({{< relref "/docs/advanced/authorization" >}}), which is passed a distinct `Action` per RPC, not by the table below.

| Method              | Type             | Description                                                         |
|---------------------|------------------|---------------------------------------------------------------------|
| `GetStats`          | Unary            | Returns aggregate statistics (pending, running, completed, failed) per queue and totals. |
| `GetStatsHistory`   | Unary            | Returns historical stats data points filtered by period (`1h`, `24h`, `7d`, `30d`). Returns completed and failed time series. |
| `ListJobs`          | Unary            | Paginated job listing with filters for status, queue, type, and free-text search. Default page size is 50, maximum is 100. Requires `UIStorage`. |
| `GetJob`            | Unary            | Returns a single job with its full details and all associated checkpoints. |
| `RetryJob`          | Unary            | Resets a failed job back to pending status so it will be picked up again. Requires `UIStorage`. |
| `DeleteJob`         | Unary            | Permanently removes a job from storage. Requires `UIStorage`.        |
| `BulkRetryJobs`     | Unary            | Retries multiple jobs by ID. Returns the count of successfully retried jobs plus a per-ID `skipped` list. |
| `BulkDeleteJobs`    | Unary            | Deletes multiple jobs by ID. Returns the count of successfully deleted jobs plus a per-ID `skipped` list. |
| `PauseJob`          | Unary            | Pauses a single job. Requires `WithQueue`.                           |
| `CancelJob`         | Unary            | **Terminally cancels a job.** Requires `WithQueue`.                  |
| `ResumeJob`         | Unary            | Resumes a paused job. Requires `WithQueue`.                          |
| `PauseQueue`        | Unary            | **Pauses an entire queue**, halting dispatch fleet-wide. Requires `WithQueue`. |
| `ResumeQueue`       | Unary            | Resumes a paused queue. Requires `WithQueue`.                        |
| `ListQueues`        | Unary            | Returns all queues with per-queue statistics.                        |
| `PurgeQueue`        | Unary            | Deletes jobs from a named queue filtered by status. Requires `UIStorage`. |
| `ListScheduledJobs` | Unary            | Returns all registered scheduled jobs with their schedule expressions and target queues. Requires `WithQueue`. |
| `GetWorkflow`       | Unary            | Returns one fan-out/fan-in workflow tree, rooted at the job's top-most ancestor. |
| `ListWorkflows`     | Unary            | Paginated listing of workflow root jobs. Requires `UIStorage`.       |
| `WatchEvents`       | Server streaming | Streams real-time job events. Supports filtering by queue names. Maximum 50 concurrent streams; additional connections receive a `ResourceExhausted` error. The stream also carries `type="heartbeat"` frames (one on open, then every 10s); clients should treat them as liveness only and ignore them as events. |

## Advanced Topics

### UIStorage Interface

The dashboard works with any `core.Storage` implementation, but provides enhanced functionality when the storage also implements the `UIStorage` interface:

```go
type UIStorage interface {
    core.Storage
    GetQueueStats(ctx context.Context) ([]*jobsv1.QueueStats, error)
    SearchJobs(ctx context.Context, filter core.JobFilter) ([]*core.Job, int64, error)
    RetryJob(ctx context.Context, jobID core.UUID) (*core.Job, error)
    DeleteJob(ctx context.Context, jobID core.UUID) error
    PurgeJobs(ctx context.Context, queue string, status core.JobStatus) (int64, error)
    GetWorkflowRoots(ctx context.Context, status string, limit, offset int) ([]*core.Job, int64, error)
}
```

`jobsv1` is `github.com/jdziat/simple-durable-jobs/v4/ui/gen/jobs/v1`. Job IDs
are `core.UUID`, a defined string type; a method that takes `string` does not
satisfy this interface.

`UIStorage` is discovered by a **type assertion**, not by a compile-time
requirement, so a storage that gets any member wrong (or omits one) produces no
build error at the call site. It silently loses the enhanced path instead. If
your custom backend is meant to satisfy it, add
`var _ ui.UIStorage = (*YourStorage)(nil)` to your package so the compiler
checks it for you.

When `UIStorage` is available:

- **GetQueueStats** runs an optimized aggregation query instead of fetching all jobs.
- **SearchJobs** supports server-side pagination, filtering, and search with no cap on total job count.
- **RetryJob** and **DeleteJob** perform direct database mutations.
- **PurgeJobs** deletes jobs from a queue by status in a single query.
- **GetWorkflowRoots** paginates workflow parent jobs for the Workflows view.

Without `UIStorage`, only `GetStats`/`ListQueues` degrade gracefully: they fall
back to `core.Storage` queries capped at 1000 jobs per status to prevent
excessive memory usage. The rest do not degrade, they fail:

- `ListJobs` returns `Unimplemented` ("ListJobs requires storage with UI search
  support"), so the whole job browser is empty.
- `ListWorkflows` returns `Unimplemented`, so the Workflows view is empty.
- `RetryJob`, `DeleteJob` and `PurgeQueue` return `Unimplemented`.
- `BulkRetryJobs` / `BulkDeleteJobs` still return `OK`, but with `count = 0` and
  every requested ID listed in `skipped`.

### Stream Limits

The `WatchEvents` endpoint enforces a maximum of 50 concurrent streaming connections. This limit is tracked with an atomic counter. When the limit is reached, new connections receive a `ResourceExhausted` error and should retry with backoff.

Streams can be filtered by queue name by passing a list of queue names in the request. When no filter is specified, all events are delivered. Each stream subscribes to the queue's event bus and forwards events until the client disconnects or the server context is cancelled.
