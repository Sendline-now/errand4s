# errand4s guides

[← back to the README](../README.md)

Each guide starts with a working example and then lists the details. Read [Getting started](getting-started.md)
first; the rest can be read in any order.

## Start here

| Guide | Read it when you want to |
| --- | --- |
| [Getting started](getting-started.md) | install the library, understand the quick start, or use another runtime or codec |
| [Coming from JobRunr](coming-from-jobrunr.md) | move jobs over one kind at a time, and drain what JobRunr has queued |

## Writing and running errands

| Guide | Read it when you want to |
| --- | --- |
| [Errands and retries](errands.md) | define an `Errand[A]`, understand `Run[A]`, states, attempts, backoff and `Permanent` |
| [Runner](runner.md) | register handlers, set concurrency, poll and reclaim, renew leases, stop gracefully |
| [Transactions](transactions.md) | enqueue in `client.withTransaction`, or understand `TxContext` and standalone MongoDB |
| [Schedules](schedules.md) | use `Cron` or `Every`, choose what happens to missed runs, read the DST policy |
| [Keys](keys.md) | prevent duplicate pending runs, or opt into the stricter running-key scope |
| [Operations](operations.md) | list dead letters, retry them, cancel or inspect a run, read queue stats |

## Storage and adapters

| Guide | Read it when you want to |
| --- | --- |
| [MongoDB](mongodb.md) | know the document, the indexes, the atomic operations and the measured query plans |
| [Testing](testing.md) | use `InMemoryErrands`, `ManualClock` and `ConformanceSuite`, or test with a real codec |
| [Runtimes](runtimes.md) | compare the four runtimes, understand the two effect imports, or write your own runtime |
| [Observability](observability.md) | register metrics, render the Grafana dashboard, log lifecycle events without payloads |
| [Errors](errors.md) | interpret `CodecException`, `Permanent`, `Late`, `Change` and MongoDB errors |

## Other documents

* [CHANGELOG.md](../CHANGELOG.md): what changed in each release.
* [COMPATIBILITY.md](../COMPATIBILITY.md): supported versions and the stability policy.
* [DESIGN.md](../DESIGN.md): why the API has the shape it has.
* [BENCHMARKS.md](../BENCHMARKS.md): errand4s next to JobRunr and a plain driver loop on MongoDB, and how to run it.
* [ROADMAP.md](../ROADMAP.md): what is not covered yet.
* [examples/](../examples/src/main/scala/errand4s/examples): runnable applications for cats-effect and the in-memory store.
