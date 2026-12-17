# Changelog

[← back to the README](README.md)

Notable changes per release. Binary compatibility rules and upgrade notes are in
[COMPATIBILITY.md](COMPATIBILITY.md); what is left out is in [ROADMAP.md](ROADMAP.md).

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
