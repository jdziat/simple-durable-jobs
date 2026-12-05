# Simple Durable Jobs

[![Go Reference](https://pkg.go.dev/badge/github.com/jdziat/simple-durable-jobs/v4.svg)](https://pkg.go.dev/github.com/jdziat/simple-durable-jobs/v4)
[![CI](https://github.com/jdziat/simple-durable-jobs/actions/workflows/ci.yml/badge.svg)](https://github.com/jdziat/simple-durable-jobs/actions/workflows/ci.yml)
[![Go Report Card](https://goreportcard.com/badge/github.com/jdziat/simple-durable-jobs/v4)](https://goreportcard.com/report/github.com/jdziat/simple-durable-jobs/v4)
[![codecov](https://codecov.io/gh/jdziat/simple-durable-jobs/branch/main/graph/badge.svg)](https://codecov.io/gh/jdziat/simple-durable-jobs)

A Go library for durable, checkpointed background jobs and workflows that runs
on the database you already have, PostgreSQL or MySQL in production, SQLite for
local development. Conceptually inspired by [River](https://riverqueue.com/) and
[Temporal](https://temporal.io/).

### What it is

An **in-process, embeddable** job system: import a package, point it at a GORM
database, register handlers, run workers. No separate server, broker, or control
plane to operate. You get durable background jobs, checkpointed multi-step
workflows, fan-out/fan-in, durable signals, scheduling, and an optional embedded
dashboard, in one dependency.

### When to choose it

- You're a **Go team already on Postgres/MySQL** and want durable jobs and light
  workflows without standing up Temporal or another service.
- You want crash-safe, checkpointed multi-step jobs with a small operational
  footprint.

Reach for **Temporal** instead if you need full deterministic workflow replay,
workflow queries, and versioning at scale; for **River** if you want a
Postgres-only, single-purpose job queue with a larger team behind it. This
library deliberately trades some of that surface area for "one import, your
existing database."

### What it guarantees (and asks of you)

Execution is **at-least-once**: handlers and `Call()` steps re-run from their
last checkpoint after a crash, so **handlers must be idempotent**. Jobs are
durable and designed not to be silently lost, and a job has a single active
owner, lock timing is anchored to the database clock, so worker clock skew
can't reclaim a live lock. See **[Guarantees & Production Readiness](https://jdziat.github.io/simple-durable-jobs/docs/advanced/guarantees/)**
for the AS-IS warranty disclaimer, high-risk-use exclusion, full contract,
backend support tiers, and crash-recovery tuning.

## Documentation

- [Getting Started](https://jdziat.github.io/simple-durable-jobs/docs/getting-started/)
- [API Reference](https://jdziat.github.io/simple-durable-jobs/docs/api-reference/)
- [Typed API](https://jdziat.github.io/simple-durable-jobs/docs/api-reference/typed-api/) - Compile-time checked job definitions over the same durable queue
- [Examples](https://jdziat.github.io/simple-durable-jobs/docs/examples/)
- [Benchmarks](https://jdziat.github.io/simple-durable-jobs/docs/benchmarks/) - Measured numbers, methodology, and throughput tuning
- [Choosing a Job System](https://jdziat.github.io/simple-durable-jobs/docs/comparison/) - A comparison of River, Temporal, and Asynq
- [Migrating from River](https://jdziat.github.io/simple-durable-jobs/docs/migrating-from-river/) / [Migrating from Asynq](https://jdziat.github.io/simple-durable-jobs/docs/migrating-from-asynq/)
- [Migrating from v2 to v4](https://jdziat.github.io/simple-durable-jobs/docs/migration-v2-to-v3/) - `/v4` import-path, API, and schema conversion notes
- [Migrating from v1 to v2](https://jdziat.github.io/simple-durable-jobs/docs/migration-v1-to-v2/) - Mechanical `/v2` import-path migration and storage rename notes
- [Embedded Web UI](https://jdziat.github.io/simple-durable-jobs/docs/embedded-ui/)
- [Live Demo](https://jdziat.github.io/simple-durable-jobs/docs/live-demo/)
- [Guarantees & Production Readiness](https://jdziat.github.io/simple-durable-jobs/docs/advanced/guarantees/) - Execution semantics, backend tiers, crash-recovery tuning
- [Production Operations](https://jdziat.github.io/simple-durable-jobs/docs/production-ops/) - Deployment topology, migrations, graceful drain, health probes, CLI, throughput tuning, metrics, DLQ, and retention runbooks
- [Advanced Topics](https://jdziat.github.io/simple-durable-jobs/docs/advanced/) - Transactional enqueue, dead-letter queue, retention/GC, rate limiting, concurrency caps, metrics, workflow versioning, payload codec, execution middleware, dashboard authorization, and testing utilities

## Features

- **Background Jobs** - Fire-and-forget task processing
- **Durable Workflows** - Multi-step workflows with automatic checkpointing
- **Durable Signals** - send/wait/check/drain for cross-job and external coordination
- **Durable Timers** - Sleep and SleepUntil pause workflows without occupying worker slots
- **Fan-Out/Fan-In** - Spawn parallel sub-jobs, wait for results, aggregate
- **Crash Recovery** - Jobs resume from the last successful checkpoint
- **Pause / Resume / Cancel** - Pause, resume, or terminally cancel jobs, queues, or workers (graceful or aggressive); cancel also terminates fan-out children
- **Scheduled Jobs** - Cron, daily, weekly, and interval-based scheduling
- **Priority Queues** - Higher priority jobs run first
- **Transactional Enqueue** - Enqueue inside your own DB transaction (outbox pattern) so business rows and jobs commit together
- **Transactional Checkpoints** - Save phase checkpoints in the same DB transaction as the business effect they protect
- **Job Metadata & Multi-tenancy** - Persist tenant labels and metadata tags for programmatic search, fairness controls, and operations
- **Batch Enqueue & Dequeue** - Bulk insert plus buffered worker-side batch dequeue for throughput
- **Concurrency Caps** - Fleet-wide and per-key concurrency limits
- **Rate Limiting** - Per-queue token buckets and an optional fleet-wide limiter (throttle waits don't burn retry attempts)
- **Retries with Backoff** - Configurable retry logic with exponential backoff and jitter
- **Dead-Letter Queue** - Explicit dead-letter metadata with list/count/requeue triage
- **Retention / GC** - **On by default.** A worker built with no retention options prunes completed jobs after 30 days, failed/cancelled after 90, and consumed signals after 7; none of that is opt-in, so plan external archival inside those windows. A one-time WARN is logged only when retention is explicitly DISABLED. Opt-in transactional checkpoint GC (`RetentionDeleteCheckpointsOnComplete`) additionally bounds checkpoint growth
- **Execution Middleware** - Interceptors that wrap handler execution
- **Payload Codec** - Pluggable encryption-at-rest for job arguments, results, checkpoints, and error text (`last_error` and the dead-letter reason suffix) (opt-in; encrypts the listed fields at the application/storage boundary, and is not whole-database encryption or a compliance attestation.)
- **Workflow Versioning** - GetVersion markers to evolve in-flight workflows safely across deploys
- **Metrics** - Optional Prometheus / OpenTelemetry metrics exporter (queue depth, latency, throughput, failures)
- **Observability** - Hooks, event streams, OpenTelemetry tracing, and an embedded web dashboard
- **Embedded Web UI** - Real-time monitoring dashboard with stats, event streaming, and job actions (incl. cancel)
- **Dashboard Authorization** - Optional per-action authorization for mutating dashboard RPCs
- **Operations CLI (`sdj`)** - Inspect, requeue, purge, and operate jobs from the [`sdj` binary](./docs/content/docs/production-ops.md)
- **Stale Lock Reaper** - Automatically reclaims stuck running jobs after worker crashes
- **Connection Pool Presets** - `NewGormStorage` installs a safe bounded default pool (unbounded is no longer the default), so presets are an optional optimization, not a requirement, for different workloads
- **Testing Utilities** - The jobstest package: SQLite fixtures and enqueue assertions
- **Simple API** - Minimal boilerplate, type-safe handlers

## Installation

```bash
go get github.com/jdziat/simple-durable-jobs/v4
```

Upgrading from v2? See the [v2 to v4 migration guide](https://jdziat.github.io/simple-durable-jobs/docs/migration-v2-to-v3/).

## Quick Start

```go
package main

import (
    "context"
    "fmt"
    "log"

    jobs "github.com/jdziat/simple-durable-jobs/v4"
    "gorm.io/driver/sqlite"
    "gorm.io/gorm"
)

func main() {
    // Setup database. SafeSQLiteDSN adds the DSN parameters (WAL + busy_timeout
    // + immediate transactions) required for safe concurrent workers — without
    // them, concurrent writes transiently fail with SQLITE_BUSY/SQLITE_READONLY.
    db, err := gorm.Open(sqlite.Open(jobs.SafeSQLiteDSN("jobs.db")), &gorm.Config{})
    if err != nil {
        log.Fatal(err)
    }
    storage := jobs.NewGormStorage(db)
    if err := storage.Migrate(context.Background()); err != nil {
        log.Fatal(err)
    }

    // Create queue
    queue := jobs.New(storage)

    // Register a job handler
    queue.Register("send-email", func(ctx context.Context, args EmailArgs) error {
        fmt.Printf("Sending email to %s\n", args.To)
        return nil
    })

    // Enqueue a job
    if _, err := queue.Enqueue(context.Background(), "send-email", EmailArgs{
        To:      "user@example.com",
        Subject: "Hello!",
    }); err != nil {
        log.Fatal(err)
    }

    // Start worker
    worker := jobs.NewWorker(queue)
    if err := worker.Start(context.Background()); err != nil {
        log.Fatal(err)
    }
}

type EmailArgs struct {
    To      string `json:"to"`
    Subject string `json:"subject"`
}
```

Prefer compile-time checked producer handles? See the [typed API reference](https://jdziat.github.io/simple-durable-jobs/docs/api-reference/typed-api/) for `Define`, `DeclareUnchecked`, `DefineVoid`, and typed `Enqueue`/`Call`/`Load`.

## Durable Workflows

Build multi-step workflows where each step is checkpointed. If a workflow fails, it resumes from the last successful checkpoint:

```go
// Register step handlers
queue.Register("charge-payment", func(ctx context.Context, amount int) (string, error) {
    // Process payment...
    return "receipt-123", nil
})

queue.Register("ship-order", func(ctx context.Context, items []string) error {
    // Ship items...
    return nil
})

// Register workflow that uses checkpointed calls
queue.Register("process-order", func(ctx context.Context, order Order) error {
    // Step 1: Charge payment (checkpointed)
    receipt, err := jobs.Call[string](ctx, "charge-payment", order.Amount)
    if err != nil {
        return err
    }

    // Step 2: Ship order (checkpointed)
    // If this fails, step 1 won't re-execute on retry
    _, err = jobs.Call[any](ctx, "ship-order", order.Items)
    return err
})
```

## Fan-Out/Fan-In

Process items in parallel using sub-jobs, then aggregate results:

```go
// Register sub-job handler
queue.Register("process-item", func(ctx context.Context, item Item) (Result, error) {
    // Process individual item...
    return Result{ID: item.ID, Status: "done"}, nil
})

// Register parent job that fans out
queue.Register("batch-process", func(ctx context.Context, items []Item) error {
    // Create sub-jobs for each item
    subJobs := make([]jobs.SubJob, len(items))
    for i, item := range items {
        subJobs[i] = jobs.Sub("process-item", item)
    }

    // Fan-out: spawn all sub-jobs in parallel, wait for results
    results, err := jobs.FanOut[Result](ctx, subJobs, jobs.FailFast())
    if err != nil {
        return err
    }

    // Aggregate successful results
    processed := jobs.Values(results)
    fmt.Printf("Processed %d items\n", len(processed))
    return nil
})
```

### Fan-Out Strategies

```go
// Fail immediately on first sub-job failure
jobs.FanOut[T](ctx, subJobs, jobs.FailFast())

// Wait for all sub-jobs, return partial results
jobs.FanOut[T](ctx, subJobs, jobs.CollectAll())

// Succeed if at least 80% of sub-jobs complete
jobs.FanOut[T](ctx, subJobs, jobs.Threshold(0.8))
```

### Fan-Out Options

```go
jobs.FanOut[T](ctx, subJobs,
    jobs.FailFast(),                      // Strategy
    jobs.WithFanOutQueue("batch"),        // Run sub-jobs on specific queue
    jobs.WithFanOutRetries(5),            // Sub-job retry count
    jobs.WithFanOutTimeout(1*time.Hour),  // Total fan-out timeout
    jobs.CancelOnParentFailure(),         // Cancel sub-jobs if parent fails
)
```

### Result Helpers

```go
results, _ := jobs.FanOut[T](ctx, subJobs, jobs.CollectAll())

// Extract successful values
values := jobs.Values(results)

// Split into successes and failures
successes, failures := jobs.Partition(results)

// Check if all succeeded
if jobs.AllSucceeded(results) {
    // ...
}
```

## Pause/Resume

Pause and resume at three levels: individual jobs, entire queues, or workers.

```go
// Pause/resume a pending or waiting job
queue.PauseJob(ctx, jobID)
queue.ResumeJob(ctx, jobID)

// Cancel a running job
queue.PauseJob(ctx, jobID, jobs.WithPauseMode(jobs.PauseModeAggressive))

// Pause/resume an entire queue (stops dequeuing)
queue.PauseQueue(ctx, "emails")
queue.ResumeQueue(ctx, "emails")

// Pause/resume a worker
worker.Pause(jobs.PauseModeGraceful)    // Let running jobs finish
worker.Pause(jobs.PauseModeAggressive)  // Cancel running jobs immediately
worker.Resume()

// Check pause status
paused, _ := queue.IsJobPaused(ctx, jobID)
paused, _ = queue.IsQueuePaused(ctx, "emails")
```

## Embedded Web UI

Mount a real-time monitoring dashboard into your existing HTTP server:

```go
import "github.com/jdziat/simple-durable-jobs/v4/ui"

ctx, cancel := context.WithCancel(context.Background())
defer cancel()

mux.Handle("/jobs/", http.StripPrefix("/jobs", ui.Handler(storage,
    ui.WithQueue(queue),             // Enable event streaming and scheduled jobs view
    ui.WithContext(ctx),             // Lifecycle context for background workers
    ui.WithStatsRetention(7*24*time.Hour), // How long to keep stats (default: 31 days)
    ui.WithMiddleware(authMiddleware),      // Wrap with auth, logging, etc.
)))
```

The dashboard opens on a verdict (*All clear* or *Needs attention*) and provides:
- A status strip on every page (failed jobs, failure rate, oldest pending job, no workers) that says **Stale** rather than *All clear* when it cannot vouch for its data
- Live updates over a `WatchEvents` stream with a heartbeat, a polling fallback, and a pause control that freezes lists for reading
- Job browser with URL-backed filters (status, queue, type, tenant, time range, metadata), saved views, keyboard shortcuts (`?` lists them), and bulk retry/delete with guarded confirmations
- Job detail with the cause of a failure first, a lifecycle bar, large-payload viewer, checkpoints and a one-click retry that says what it will clear
- Workflow timelines drawn to scale, with a shape as well as a colour for every status
- Queue management (pause/resume, retry failed, purge by status), scheduled jobs with health, historical throughput charts
- Dark and light themes, WCAG 2.2 AA focus and contrast, reflow to 320px

## Scheduled Jobs

```go
queue.Register("cleanup", func(ctx context.Context, _ struct{}) error { return nil })
queue.Register("daily-report", func(ctx context.Context, _ struct{}) error { return nil })
queue.Register("backup", func(ctx context.Context, _ struct{}) error { return nil })
queue.Register("hourly-check", func(ctx context.Context, _ struct{}) error { return nil })

// Run every 5 minutes
if err := queue.Schedule("cleanup", nil, jobs.Every(5*time.Minute)); err != nil {
    return err
}

// Run daily at 9:00 AM
if err := queue.Schedule("daily-report", nil, jobs.Daily(9, 0)); err != nil {
    return err
}

// Run weekly on Sunday at 2:00 AM
if err := queue.Schedule("backup", nil, jobs.Weekly(time.Sunday, 2, 0)); err != nil {
    return err
}

// Use cron expressions. Cron parses eagerly and returns (Schedule, error), so a
// malformed expression fails here rather than silently never firing.
hourly, err := jobs.Cron("0 * * * *")
if err != nil {
    return err
}
if err := queue.Schedule("hourly-check", nil, hourly); err != nil {
    return err
}

// Start worker with scheduler enabled
worker := jobs.NewWorker(queue, jobs.WithScheduler(true))
```

## Job Options

```go
queue.Enqueue(ctx, "task", args,
    jobs.Priority(100),                   // Higher priority runs first
    jobs.Retries(5),                      // Max retry attempts
    jobs.Delay(10 * time.Second),         // Delay execution
    jobs.At(scheduledAt),                 // Run at a specific time
    jobs.Timeout(30 * time.Minute),       // Enforced: handler ctx is cancelled at the deadline
    jobs.QueueOpt("critical"),            // Assign to named queue
    jobs.WithTenant("tenant-a"),          // Persist tenant owner label
    jobs.WithMeta("region", "us"),        // Add queryable metadata
    jobs.Unique("order-123"),             // Deduplicate by key; ErrDuplicateJob if taken
    jobs.Determinism(jobs.Strict),        // Policy for Call() replay on restart
)
```

See the [multi-tenancy guide](./docs/content/docs/advanced/multi-tenancy.md)
for tenant labels, metadata, and per-tenant fairness controls.

## Observability

```go
// Hooks
queue.OnJobStart(func(ctx context.Context, job *jobs.Job) {
    log.Printf("Job %s started", job.ID)
})

queue.OnJobComplete(func(ctx context.Context, job *jobs.Job) {
    log.Printf("Job %s completed", job.ID)
})

queue.OnJobFail(func(ctx context.Context, job *jobs.Job, err error) {
    log.Printf("Job %s failed: %v", job.ID, err)
})

// Event stream
events := queue.Events()
defer queue.Unsubscribe(events) // Clean up when done
go func() {
    for event := range events {
        switch e := event.(type) {
        case *jobs.JobStarted:
            // Handle start
        case *jobs.JobCompleted:
            // Handle completion
        case *jobs.JobFailed:
            // Handle failure
        case *jobs.JobPaused:
            // Handle pause
        case *jobs.JobReclaimed:
            // A stale lock was reclaimed after a presumed worker crash
            // (Reason == jobs.ReclaimReasonStaleLock) — a crash leading-indicator.
            // Also observable via queue.OnJobReclaimed(...) and the
            // jobs.leases.reclaimed metric counter.
        }
    }
}()

// Custom ephemeral events
queue.EmitCustomEvent(jobID, "progress", map[string]any{"pct": 75})
```

### OpenTelemetry Tracing

Optional distributed tracing via the `pkg/otel` sub-package. Trace context propagates
from enqueue to worker execution automatically.

```go
import jobsotel "github.com/jdziat/simple-durable-jobs/v4/pkg/otel"

// Instrument the queue (uses global TracerProvider by default)
jobsotel.Instrument(queue)

// Or provide a custom TracerProvider
jobsotel.Instrument(queue, jobsotel.WithTracerProvider(tp))
```

This creates spans for:
- `job.enqueue`, when a job is enqueued (producer span)
- `job.process {type}`, when a job is executed by a worker (consumer span, child of enqueue)
- `job.retry`, span event when a job is retried

Span attributes include `job.id`, `job.type`, `job.queue`, `job.attempt`, and `job.priority`.

## Worker Configuration

```go
worker := jobs.NewWorker(queue, 
    jobs.WorkerQueue("default", jobs.Concurrency(10)),
    jobs.WorkerQueue("critical", jobs.Concurrency(5)),
    jobs.WithScheduler(true),
    jobs.WithPollInterval(500 * time.Millisecond),
)
```

## Error Handling

When a top-level handler returns both an error and nonzero, JSON-serializable
output, the output is included in the failure message (subject to error-message
redaction and length limits). Return recovery details such as a retained checkout
path this way so they remain visible on failed jobs. The job still fails or
retries normally; this output is not stored as a successful result.

```go
// Don't retry this job
return jobs.NoRetry(errors.New("invalid input"))

// Retry after specific duration
return jobs.RetryAfter(5 * time.Minute, errors.New("rate limited"))
```

When polling for a job's result, `jobs.LoadResult[T]` returns sentinel errors you
can discriminate with `errors.Is` to decide whether to keep polling or stop:

```go
result, err := jobs.LoadResult[ResultT](ctx, queue, jobID)
switch {
case err == nil:
    // result is ready
case errors.Is(err, jobs.ErrJobNotCompleted):
    // still non-terminal (pending/running/retrying/waiting/paused) — keep polling
case errors.Is(err, jobs.ErrJobFailed):
    // job failed; the wrapped error embeds the job's last error
case errors.Is(err, jobs.ErrJobCancelled):
    // job was cancelled — stop polling
}
```

## Database Support

The library uses GORM, supporting:

- **SQLite** - Great for development and single-instance deployments
- **PostgreSQL** - Recommended for production and distributed workers
- **MySQL** - Supported via GORM drivers

```go
// PostgreSQL
import "gorm.io/driver/postgres"

db, err := gorm.Open(postgres.Open("host=localhost user=app dbname=jobs"), &gorm.Config{})
if err != nil {
    log.Fatal(err)
}
storage := jobs.NewGormStorage(db)

// With connection pool tuning. NewGormStorageWithPool returns (*GormStorage,
// error), and WithPoolConfig adapts any PoolConfig — the presets included — to
// the PoolOption it takes.
tuned, err := jobs.NewGormStorageWithPool(db, jobs.WithPoolConfig(jobs.HighConcurrencyPoolConfig()))
if err != nil {
    log.Fatal(err)
}
```

`NewGormStorage(db)` applies a safe bounded default pool unless the pool is
already sized, `DefaultPoolConfig` (25 max open / 10 idle / 5m lifetime / 1m
idle) for PostgreSQL and MySQL, and a small SQLite-safe pool (4 open / 2 idle,
no connection expiry) for SQLite. The default is skipped if you size the pool
before constructing storage or use `NewGormStorageWithPool` (including an
explicit `MaxOpenConns(0)` for unbounded), so presets are an optional
optimization rather than a requirement to be safe.

## Package Structure

The library is organized into a layered architecture with a clean facade:

```
simple-durable-jobs/
├── jobs.go                    # Root facade - import this package
├── pause.go                   # Standalone pause/resume functions
├── cmd/sdj/                   # Operations CLI
├── docs/                      # Documentation site (Hugo + Hextra theme, own go.mod)
├── pkg/
│   ├── codec/                 # pkg/codec: payload codecs, including secretbox encryption-at-rest
│   ├── core/                  # Domain models (Job, FanOut, Storage, Event, errors)
│   ├── storage/               # GormStorage implementation
│   ├── queue/                 # Queue orchestration, event system, pause operations
│   ├── worker/                # Worker processing, pause/resume, configuration
│   ├── schedule/              # Schedule implementations (Every, Daily, Cron)
│   ├── call/                  # Durable Call[T] function
│   ├── fanout/                # Fan-out/fan-in patterns (Sub, FanOut, helpers)
│   ├── signal/                # pkg/signal: durable workflow signals and timers
│   ├── typed/                 # pkg/typed: typed definitions and workflow primitives
│   ├── metrics/               # pkg/metrics: Prometheus/OpenTelemetry metrics
│   ├── otel/                  # Optional OpenTelemetry tracing integration
│   ├── jobctx/                # Job context helpers (JobFromContext, phase checkpoints)
│   ├── security/              # Validation and sanitization
│   └── internal/              # Private implementation details
├── ui/                        # Embeddable web UI dashboard
│   ├── frontend/              # Svelte SPA (built with Vite)
│   ├── handler.go             # HTTP handler factory
│   ├── options.go             # UI configuration options
│   ├── service.go             # Connect-RPC service implementation
│   ├── stats_collector.go     # Event-driven stats aggregation
│   └── gen/                   # Generated protobuf/Connect-RPC code
└── examples/                  # Usage examples
```

Users should import the root package:

```go
import jobs "github.com/jdziat/simple-durable-jobs/v4"
```

All public types and functions are re-exported through the facade for a clean API.

## Examples

- [Basic Usage](./examples/basic/) - Simple job processing
- [Typed API](./examples/typed/) - Typed definitions, enqueue, calls, and result loading
- [Workflows](./examples/workflow/) - Multi-step durable workflows
- [Scheduled Jobs](./examples/scheduled/) - Recurring job scheduling
- [Distributed](./examples/distributed/) - Multiple workers
- [Durable Agent](./examples/agent/) - AI-agent loop with checkpointed LLM steps, durable sleep, and a human approval gate
- [Signals](./examples/signals/) - Human-in-the-loop approval via durable signals
- [Transactional Enqueue](./examples/transactional-enqueue/) - Outbox pattern with a caller-supplied transaction
- [Metrics](./examples/metrics/) - Prometheus exporter wired and scraped
- [Rate Limiting](./examples/ratelimit/) - Queue rate limits and per-key concurrency caps

## License

MIT License - see [LICENSE](./LICENSE) for details.
