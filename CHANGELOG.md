# Changelog

[← back to the README](README.md)

Notable changes per release. Binary compatibility rules and upgrade notes are in
[COMPATIBILITY.md](COMPATIBILITY.md); what is left out is in [ROADMAP.md](ROADMAP.md).

## 0.2.0

A backwards-incompatible minor release; see [COMPATIBILITY.md](COMPATIBILITY.md#migration-from-010) for the
upgrade steps. MongoDB queues from 0.1 need the legacy `unique_key_active` index dropped once.

### Added

- Caller-chosen ids for idempotent enqueue: `enqueueAuto(submission, id = RunId("letter:42"))`. An id that
  exists in any state adds nothing and `Enqueued.state` reports its state.
- Per-errand `timeout` and `lease` overrides on `handle`, `Errand.withRetention`, `onDead` callbacks with the
  decoded run and failure, `runner.runDue` for one-shot draining, and `deadOnTimeout`/`retryOnTimeout` for the
  timeout outcome.
- `deadRetention`, `dropPayloadOnFinish`, per-errand key scopes (`Errand.withKeyScope`), labels per errand in
  `ErrandMetrics.create(names)` and `ErrandGauges.observe(errands, names, timeout)`.
- `EnqueueOptions`, `HandlerOptions` and `MongoErrandsConfig` with `with…` methods; `handleWith`.
- `BsonErrands`, `findByKey` on `ErrandPosting`, `ErrandDashboard.rows`, `unscheduleExcept`/`unscheduleExceptAuto`.
- `Inspected.expiresAt`; retry and dead events/log records carry `errorClass`; `claimed` logs at debug.

### Changed

- Published artifact names are now `errand4s-mongo4s` (formerly `errand4s-mongo`) and
  `errand4s-metrics4s-grafana` (formerly `errand4s-grafana`); Scala package names are unchanged.
- `MongoInstances` codec priority is `BsonDocumentCodec`, then `WireCodec`, then `BsonCodec`.
- `AlreadyQueued` carries the state and `enqueue`/`ErrandPosting` settings move to `EnqueueOptions`.
- `MongoErrands.create` accepts `MongoErrandsConfig`; `MongoInstances` now has the documented priority.
- Handler timeouts cancel and wait for the handler; blocking and uncancelable handlers are documented in
  [Runner](docs/runner.md).
- Key indexes are always `unique_key_pending` and `unique_key_strict`; changing the store-level `keyScope` no
  longer conflicts, and both scopes can share a collection.

### Fixed

- `Errand` rejects empty names and names with leading/trailing whitespace at construction; negative retention
  is refused and zero is documented.
- Per-kind stats use indexed aggregation instead of scanning finished runs.
- A busy Runner yields to handlers while waiting for a slot, improving one-slot throughput.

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
