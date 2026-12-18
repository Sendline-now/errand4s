# Observability

[← back to the README](../README.md) · [all guides](README.md)

The two integrations are separate modules; neither is needed by core or the Mongo store.

```scala
libraryDependencies ++= Seq(
  "now.sendline" %% "errand4s-metrics4s"         % "0.2.1",
  "now.sendline" %% "errand4s-metrics4s-grafana" % "0.2.1",
  "now.sendline" %% "errand4s-logging4s"         % "0.2.1",
)
```

* [Metrics: definitions](#metrics-definitions)
* [Registering and recording](#registering-and-recording)
* [Gauges read at scrape time](#gauges-read-at-scrape-time)
* [The dashboard and max vs sum](#the-dashboard-and-max-vs-sum)
* [Logging](#logging)
* [What never appears in logs or metrics](#what-never-appears-in-logs-or-metrics)

## Metrics: definitions

`errand4s.metrics.ErrandMetricDefinitions` contains metrics4s definitions:

| Definition | Kind | Meaning |
| --- | --- | --- |
| `errand_ready_oldest_age_seconds` | Gauge (seconds) | **the main metric**: server now minus `runAt` of the oldest due pending run; zero when none |
| `errand_ready` | Gauge | number of due pending runs |
| `errand_running` | Gauge | running claims |
| `errand_dead` | Gauge | dead runs |
| `errand_attempts` | Counter | attempts taken |
| `errand_retries` | Counter | retryable failures that scheduled another attempt |
| `errand_runs` | Counter | handler completions |
| `errand_run_duration_seconds` | Histogram (seconds) | handler duration |
| `errand_lease_losses` | Counter | claims whose `extend`/`finish`/`fail` answered `Late` |
| `errand_abandoned` | Counter | runs buried because their worker died on the last attempt |

The definitions are unlabelled, and `ErrandMetrics.create(names)` adds one bounded `errand` label (see below). There
is never a run id, key, owner, attempt number or payload in a label.
Counters are exposed with `_total` by metrics4s; the definition names above omit that suffix, as metrics4s requires.

## Registering and recording

`ErrandMetrics.create[F]` registers the counters and the histogram and returns an `ErrandMetrics[F]` with
`recordAttempt()`, `recordRetry()`, `recordRun(duration)`, `recordLeaseLoss()`, `recordAbandoned(count)`. The `Metrics[F]` instance comes
from your metrics4s backend (Prometheus, or `MetricsTestkit()` in tests); the `Effect[F]` is `errand4s.Effect[F]`.

```scala
import metrics4s.Metrics
import errand4s.metrics.ErrandMetrics

for
  metrics <- ErrandMetrics.create[IO]
  _ <- metrics.recordAttempt()
  _ <- metrics.recordRun(42.millis)
yield ()
```

The counters/histograms are per Runner process: Prometheus should sum them across targets. Connect them with
`runner.observe(metrics.observer)`: `Claimed` records an attempt, `Retried` a retry, `Done`/`Dead` a run and its
duration, `LeaseLost` a lease loss, and `Abandoned` the runs whose worker died on the last attempt. The observer runs after the database outcome write, never inside a
transaction body.

For per-errand series, `ErrandMetrics.create(names)` registers the same counters and histogram with one bounded
`errand` label. Register exactly the closed set of names the Runner handles. The result has
`recordAttempt(errand)`, `recordRetry(errand)`, `recordRun(errand, duration)`, `recordLeaseLoss(errand)` and an
`observer`; an event for a name outside `names` is ignored. `errand_abandoned` is registered beside them without
a label and counted as one total, because the reap does not identify a kind. This makes a slow pass and a fast
letter separate histogram series.

## Gauges read at scrape time

`ErrandGauges.observe(errands, timeout)` registers the four gauges as metrics4s observable gauges. It reads
`errands.stats` when Prometheus scrapes, so it sees committed database state regardless of which copy handled
what:

```scala
import errand4s.metrics.ErrandGauges

val allocation = ErrandGauges.observe(errands, 5.seconds)
allocation.use(_ => IO.never) // the gauges are registered while the allocation is open
```

It needs `Dispatch[F]` from metrics4s's runtime (the same metrics4s cats/`zio`/`kyo`/rapid instances you
already import to build the metrics backend). A failed/timed-out read is dropped by metrics4s and counted by its
own callback-error metric; it does not break the scrape. Because every copy reports the same database value, the
values are identical across pods. `oldestReadyAge` is reported as zero when there is no ready run, so the main
alert is "oldest ready age above the acceptable delay": it rises when work is stuck even if queue length looks
small. Dead count alerts separately; dead runs do not disappear by themselves unless `deadRetention` is set.

`ErrandGauges.observe(errands, names, timeout)` registers the same four gauges labelled by those names. It reads
`errands.statsByKind` once per scrape. The Mongo implementation aggregates pending, running and dead counts and
the oldest pending `runAt` separately; the partial indexes keep finished runs out of that read.

## The dashboard and max vs sum

`errand4s.grafana.ErrandDashboard.dashboard` is a `metrics4s.grafana.Dashboard` built from the same definitions.
`dashboard.render` gives JSON for Grafana; it has two rows, and `ErrandDashboard.rows` exposes the same two
`metrics4s.grafana.Row` values for an application's own dashboard:

* **Is the queue moving?** — oldest ready age, ready, running and dead gauges, one line per errand;
* **Processing** — rates of attempts, retries, runs, lease losses and abandoned runs, and p50/p95/p99 handler duration.

Every copy reports the same database value, so summing a gauge across pods would multiply the queue by the number
of copies. The panels therefore take **`max by (errand)`**: the value of each errand, read once. The numbers at the
top add those up, `sum(max by (errand) (errand_ready))`, which is the whole queue whether the gauges carry the
`errand` label or not. The oldest ready age at the top is `max`, the oldest of all errands. Counters and histograms
use `sum`/rate across targets. `ErrandDashboardSpec` reads the rendered JSON and checks these queries.
`metrics4s-grafana` renders the dashboard from the definitions, so a renamed metric cannot leave a stale panel
behind.

## Logging

`errand4s.logging.ErrandLogging[F]` wraps an existing `logging4s` `Logging[F]`:

```scala
import errand4s.logging.ErrandLogging

val log = ErrandLogging[IO] // given logging4s.core.Logging[IO]
val runId = "0193d1e2-7f3a-7b10-8b3c-6e9a2d1f4c55"
log.claimed("send-letter", runId, attempt = 1, maxAttempts = 8)
log.done("send-letter", runId, 1, 8, durationMs = 120)
log.retry("send-letter", runId, 1, 8, durationMs = 120)
log.dead("send-letter", runId, 8, 8, durationMs = 120)
log.leaseLost("send-letter", runId, 2, 8)
log.cancelObserved("send-letter", runId, 1, 8)
log.shutdownReturned("send-letter", runId, 1, 8)
```

Each call logs an `ErrandLogRecord(event, errand, runId, attempt, maxAttempts, durationMs, outcome, errorClass)`
with the event name as the message. It contains no payload, key, owner or error message. Call the methods after the
database write (or after a confirmed lost lease), never inside a transaction body. `ErrandLogging.observer` maps
every `RunnerEvent` (`Claimed`, `Done`, `Retried`, `Dead`, `LeaseLost`, `Returned`, `Abandoned`, `OnDeadFailed`,
`PollFailed`) to these methods; install it with `runner.observe(logging.observer)`. `claimed` is logged at debug
(two info lines per frequent run are too much); `retry`, `dead`, `onDeadFailed` and `pollFailed` put the class name
of the error in `errorClass`, never the error message.

`DeadLetter.lastError` in the database contains the error kind and a bounded message for operators. Fetch it with
[`inspect`](operations.md#inspect)/`deadLetters`; do not log whole `Inspected` values. A user who wants the cause
in logs can attach their own handler wrapper and decide what is safe to include.

## What never appears in logs or metrics

Payloads, keys, retry payloads, schedule payloads, owner strings, run ids in metric labels, handler error text in
default logs. Logs carry run id/name/attempt/duration/outcome for correlation; metrics carry only names/counts
and durations. The Mongo store emits no logs itself beyond errors returned to the caller (driver logging is
configured separately through the MongoDB driver/SLF4J).
