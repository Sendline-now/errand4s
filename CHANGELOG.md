# Changelog

[← back to the README](README.md)

Notable changes per release. Binary compatibility rules and upgrade notes are in
[COMPATIBILITY.md](COMPATIBILITY.md); what is left out is in [ROADMAP.md](ROADMAP.md).

## Unreleased

### Changed

- ZIO 2.2.0, logging4s 7.3.0 and metrics4s 3.1.0.

## 1.1.0

Binary compatible with `1.0.0`.

### Added

- **`errand4s-ox`, a fifth runtime.** On [ox](https://ox.softwaremill.com) a handler is a plain function and the Runner runs
  in a `supervised` scope. When the scope ends, running handlers get `shutdownGrace`. Needs JDK 21. See
  [Runtimes](docs/runtimes.md#direct-style-on-ox).

### Changed

- The loops of the Runner and `enqueueAll` use constant stack on every runtime.
- `bridge4s` `1.0.1` and `mongo4s` `8.0.1`.
- The schedule check of `ConformanceSuite` waits for a schedule of `10 * lease`, so a slow server does not fail it. The suite takes
  about a second longer.

## 1.0.0

The first stable release. Breaks now wait for the next major version. Not binary compatible with `0.4.x`: recompile. Stored
runs stay readable. See [Upgrading from 0.4.x to 1.0.0](COMPATIBILITY.md#upgrading-from-04x-to-100).

### Changed

- The effects of all runtimes come from [bridge4s](https://github.com/Sendline-now/bridge4s) `1.0.0`. `errand4s.Effect` is `bridge4s.AsyncEffect`.
- `errand4s-mongo4s` needs mongo4s `8.0.0`.

### Fixed

- A Runner advances its schedules while all of its slots are busy. It used to stop until a handler finished, so the
  occurrences that came due in between were treated as missed: with the default `Missed.Once` only one of them ran.
- `errand4s-kyo`: `Fiber.cancel` returns when the fiber is canceled before it has begun. It used to wait forever for a
  finalizer that such a fiber never registers, so a job canceled at the moment its handler started could leave a
  waiting fiber behind.
- A Runner whose `shutdownGrace` ends while it is starting a claimed run no longer starts the handler. The handler
  used to begin after the Runner had stopped, where nothing canceled it, and its run could stay in the running state.
  It took a grace of zero, or one that ended at that very moment. The run now goes back to the queue before `run` or
  `runDue` ends, within the five seconds a stop waits for the database.

### Dependencies

- bridge4s 1.0.0, mongo4s 8.0.0, metrics4s 3.0.0, logging4s 7.2.1 and cats-effect 3.7.2. The build uses sbt 2.1.4.

## 0.4.0

Binary compatible with 0.2.x and 0.3.0, which MiMa checks. The stored documents and the indexes are the same.

### Changed

- A `take` for several free slots claims them at the same time. The MongoDB store used to send its claims one after
  another, so a Runner with 8 slots waited for 8 round trips before the last handler started. Each claim is still one
  atomic `findOneAndUpdate`, so no two of them get the same run.
- A waiting Runner is woken by a signal. It used to sleep in steps of a millisecond while its slots were busy and of
  50 ms while it had nothing to do, and look at a flag after each step. A handler that finishes, or an enqueue in the
  same process, now ends the wait at once.

  With both changes a Runner with 8 slots runs 1,000 empty jobs on a MongoDB replica set in 1.14 s, where JobRunr takes
  1.21 s and a plain driver loop 0.86 s on the same machine in the same run; before, errand4s took 1.6 times as long
  as JobRunr. A job enqueued in the same process starts after 11 ms on average, and it was 37 ms.

### Added

- `Effect.await(signal: CompletableFuture[Unit])`, which the Runner waits on. It has a default that looks at the
  future every millisecond, so an `Effect` of your own keeps working unchanged; the four runtime modules override it
  to be resumed by the future itself.

### Dependencies

- metrics4s 2.1.1 and ZIO 2.1.28. The build uses sbt 2.1.3.

## 0.3.0

Binary compatible with 0.2.x, which MiMa checks: this release only adds to the API. The stored documents and the
indexes are the same.

### Added

- `enqueueAll` and `enqueueAllAuto` enqueue a list and answer one `Enqueued` per entry, in order. They take a list of
  submissions and an optional `after`, or pairs of a submission and its `EnqueueOptions`. Keys and ids follow the same
  rules as a single enqueue, also when one repeats inside the list. On MongoDB the entries without a key or an id are
  one `insertMany`, with the server's time read once, and the others one unordered bulk write of upserts; an entry with
  both an id and a key is enqueued on its own. The in-memory store enqueues the entries one after another.

  Enqueueing 100 jobs took 132 ms one call at a time and takes 3.5 ms with `enqueueAll`, where JobRunr takes 3.2 ms
  and a plain `insertMany` 2.0 ms on the same machine. See [BENCHMARKS.md](BENCHMARKS.md#enqueueing).

## 0.2.1

A patch release. Binary compatible with 0.2.0, which MiMa now checks; the API, the stored documents and the indexes
are the same.

### Changed

- A busy Runner wakes within a millisecond of a handler finishing. With every slot taken it used to yield and then
  sleep up to 10 ms without looking at the slots, and with a second errand it slept in steps of 50 ms. One slot ran
  1,000 empty jobs on a MongoDB replica set in 13.1 s, and now in 3.9 s; with a second, idle errand in 29.8 s, and now
  in 4.8 s.
- A poll sends fewer commands. A Runner with one errand no longer asks which kinds have work, and takes at once. Due
  schedules are found with `$$NOW`, at most once per `pollEvery`, so the server's time is read only when a schedule is
  due. A poll that finds nothing on one errand is now one `findAndModify` instead of five commands.

## 0.2.0

A minor release that breaks `0.1.0`; see [COMPATIBILITY.md](COMPATIBILITY.md#migration-from-010) for the upgrade
steps. Two artifacts are renamed. A queue from 0.1 in the strict key scope has its old index replaced on startup.

### Added

- Caller-chosen ids for an idempotent enqueue: `enqueueAuto(submission, id = RunId("letter:42"))`. An id that
  exists in any state adds nothing, and `Enqueued.state` reports its state. Concurrent enqueues of one id queue it
  once.
- Per-errand `timeout` and `lease` on `handle`, `Errand.withRetention`, `Errand.withKeyScope`, and `onDead`
  callbacks with the decoded run and the failure.
- `runner.runDue` handles what is due once and returns how many runs it claimed; `runDue(maxClaims)` bounds it.
- `deadOnTimeout` and `retryOnTimeout` choose what a handler timeout means.
- `deadRetention` and `dropPayloadOnFinish` for the store.
- `EnqueueOptions`, `HandlerOptions` and `MongoErrandsConfig`, each with a `default` value and `with…` methods;
  `handleWith`, with or without `onDead`.
- Labels per errand: `ErrandMetrics.create(names)` and `ErrandGauges.observe(errands, names, timeout)`.
- `RunnerEvent.OnDeadFailed`, logged by `ErrandLogging` at warn.
- `BsonErrands`, `findByKey` on `ErrandPosting`, `ErrandDashboard.rows`, `unscheduleExcept` and
  `unscheduleExceptAuto`, `Inspected.expiresAt`.
- Retry and dead events and log records carry `errorClass`; `claimed` is logged at debug.

### Changed

- The artifacts `errand4s-mongo` and `errand4s-grafana` are now `errand4s-mongo4s` and
  `errand4s-metrics4s-grafana`. The Scala packages did not change.
- `MongoInstances` prefers `BsonDocumentCodec`, then `WireCodec`, then `BsonCodec`.
- `Enqueued.AlreadyQueued` carries the state of the existing run.
- `MongoErrands.create` accepts a `MongoErrandsConfig`.
- The key indexes are always `unique_key_pending` and `unique_key_strict`, so a strict errand and a pending-only
  one can share a collection and the store-level `keyScope` can change. A 0.1 `unique_key_active` index is
  replaced on startup.
- A handler timeout cancels the handler and waits for it; blocking and uncancelable handlers are described in
  [Runner](docs/runner.md).
- A handler `timeout` or `lease` that is set must be at least one millisecond.
- The dashboard shows the database gauges per errand with `max by (errand)` and sums them at the top.
- `ErrandLogging.pollFailed` writes the error class to `errorClass` instead of `outcome`.

### Fixed

- An enqueue with an id could overwrite a run that another copy had just inserted and a worker had claimed, and
  both callers were told the run was new. The enqueue is now one write, and only the call that inserted the run
  gets `Queued`. In a transaction an enqueue of an existing id now writes, so a worker cannot take the run before
  the commit.
- A codec that threw while `onDead` was set left the handler slot taken for good.
- Labelled metrics did not count abandoned runs; `errand_abandoned` is now one unlabelled total beside them.
- Schedules ignored the retention of their errand; the in-memory store gave their runs seven days whatever the
  store said.
- `runDue` left its handlers running when it was cancelled or a poll failed, and could loop forever.
- The in-memory `statsByKind` listed kinds with only finished runs, which MongoDB leaves out.
- `Errand` rejects empty names and names with leading or trailing whitespace; a negative retention is refused.
- Per-kind stats use indexed aggregation instead of scanning finished runs.
- A busy Runner yields to its handlers while it waits for a slot, so one slot handles runs faster.

## 0.1.0

First public release: `errand4s` for MongoDB 6.0 and newer on Scala 3.9 LTS.

### Added

- **`errand4s-core`**:
  - `Errand[A]` with a typed payload, a retry policy with exponential or fixed backoff and bounded jitter, and `Permanent`
    for errors that are not worth repeating.
  - `Runner`: concurrency per errand, leases that are renewed while a handler runs, recovery of runs whose worker died,
    handler timeouts, events, and a stop that gives unfinished work back.
  - Schedules: `Cron` in an explicit zone and `Every` on elapsed time, with a choice for missed occurrences.
  - `ErrandPosting`, `ErrandExecution` and `Errands`, the store as the writing side, the working side and both see it.
- **`errand4s-mongo`**: `MongoErrands` on mongo4s. `enqueue` joins the caller's transaction, keys keep duplicates out of
  the queue, and dead letters can be listed, retried, cancelled and inspected.
- **`errand4s-cats`**, **`errand4s-zio`**, **`errand4s-kyo`**, **`errand4s-rapid`**: the same API on each runtime.
- **`errand4s-testkit`**: `InMemoryErrands` with a manual clock and transactions, and the `ConformanceSuite` that both
  stores pass.
- **`errand4s-metrics4s`**, **`errand4s-grafana`**, **`errand4s-logging4s`**: metrics, a dashboard built from their
  definitions, and log records without payloads.
