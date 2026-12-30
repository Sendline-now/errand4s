# Compatibility

[← back to the README](README.md)

What the artifacts promise, and which versions of Scala, Java and MongoDB are supported.

* [What the artifacts promise](#what-the-artifacts-promise)
* [Upgrading from 0.4.x to 1.0.0](#upgrading-from-04x-to-100)
* [Migration from 0.1.0](#migration-from-010)
* [What the stored documents promise](#what-the-stored-documents-promise)
* [Scala versions](#scala-versions)
* [Java versions](#java-versions)
* [MongoDB versions](#mongodb-versions)
* [Release history](#release-history)

## What the artifacts promise

* `versionScheme := "semver-spec"` describes the contract of published artifacts.
* Binary compatibility is checked by [MiMa](https://github.com/lightbend/mima) on every CI build. `1.0.0` is the baseline.
  A break waits for the next major release.
* `errand4s-kyo` sits outside that promise while Kyo is on a release candidate (`1.0.0-RC7`).

## Upgrading from 0.4.x to 1.0.0

Recompile, and move mongo4s to `8.0.0` at the same time. Stored runs and schedules stay readable, and code that enqueues and
handles errands needs no edit.

* `errand4s.Effect` is now `bridge4s.AsyncEffect`, the same as in mongo4s. A Mongo application needs only the instances of
  mongo4s, and can drop `errand4s.runtime.cats.CatsInstances.given` and the module `errand4s-cats`. Keeping both works too.
* An `Effect` of your own has more members to implement. `await` is `fromCompletableFuture`, and `randomDouble` is gone.

## Migration from 0.1.0

`0.2.0` breaks binary and source compatibility with `0.1.0`. These are the breaks, all deliberate.

### Artifacts

* `errand4s-mongo` is now `errand4s-mongo4s`, and `errand4s-grafana` is now `errand4s-metrics4s-grafana`. Change
  the dependency; the Scala packages (`errand4s.mongo`, `errand4s.grafana`) did not change. The old artifacts get
  no more releases.

### API

* `enqueue` and `enqueueAuto` gained an `id: Option[RunId] = None` parameter, and `findByKey` moved from
  `ErrandExecution` to `ErrandPosting`. Code that calls them recompiles unchanged; a class that implements
  `Errands` must add both.
* `Enqueued.AlreadyQueued` has a second field, `runState`. A pattern with one field no longer matches; use
  `AlreadyQueued(id, _)`, or `.id`, `.state` and `.isNew`.
* `RunnerEvent.Retried` and `RunnerEvent.Dead` gained `errorClass`, and `RunnerEvent.OnDeadFailed` is a new case. A
  match over `RunnerEvent` must handle it. `ErrandLogRecord` gained `errorClass`, and `ErrandLogging.retry` and
  `dead` take it.
* `Claimed` gained `retention` and `Inspected` gained `expiresAt`; code that builds them by position must add them.
* `Runner.handle` takes `timeout`, `lease` and `onDead`. A `timeout` or `lease` that is set must be at least one
  millisecond; `Some(Duration.Zero)` is refused with `InvalidConfiguration`.
* `MongoErrands.create` and `InMemoryErrands` take `deadRetention` and `dropPayloadOnFinish`, and
  `ConformanceSuite` takes `retention`, `deadRetention` and `dropPayloadOnFinish`. Named arguments keep working.
* `EnqueueOptions`, `HandlerOptions` and `MongoErrandsConfig` are new. They have a private constructor: start from
  `EnqueueOptions.default`, `HandlerOptions.default` or `MongoErrandsConfig.default` and use the `with…` methods,
  so that a later setting does not break your code. Prefer them to the named-argument overloads, which change
  whenever a setting is added.
* `MongoInstances` prefers `BsonDocumentCodec` over `WireCodec`, then `BsonCodec`. A type with both a
  `BsonDocumentCodec` and a `WireCodec` is now stored by `BsonDocumentCodec`; check that both write the same shape
  before you upgrade, or keep one of them.
* `ErrandDashboard` shows the database gauges as `max by (errand)` and sums them at the top, instead of `max`.

### Stored documents and indexes

* A runs collection from 0.1 in the strict scope (`KeyScope.PendingAndRunning`) has the unique index
  `unique_key_active`. When a 0.2.0 copy starts, `MongoErrands.create` builds `unique_key_pending` and
  `unique_key_strict` beside it and then drops it. There is nothing to do by hand. A collection from 0.1 in the
  default scope already has `unique_key_pending` and only gains `unique_key_strict`.
* During a rolling upgrade 0.1 and 0.2 copies share the queue. A 0.1 copy in the default scope works as before. A
  0.1 copy in the strict scope that is already running keeps working, but once the old index is dropped a running
  key is guarded only by the enqueue filter, not by an index, until the 0.1 copies are gone. A 0.1 copy in the
  strict scope that starts after a 0.2 copy refuses to start with `IndexConflict`, because 0.1 does not accept
  `unique_key_pending` beside the strict scope. Finish the rollout instead of restarting old copies.
* 0.2.0 writes new fields: `retentionMillis` and `nonce` on every new run, `enqueues` on every run, `strictKey` on
  the runs of a strict errand, and `retentionMillis` on a schedule whose errand sets `withRetention`. A 0.1 copy
  ignores them; when it finishes a run it uses its own store `retention` instead of the run's `retentionMillis`.
  Runs written by 0.1 have no `retentionMillis`, and 0.2.0 uses the store `retention` for them.

## What the stored documents promise

Two versions of an application, and of this library, share one queue during a deployment. The fields of the documents and
the names of the indexes are therefore part of the contract. A release that changes what a field means, or removes one,
says here how to migrate. How your own payloads may change is in [MongoDB](docs/mongodb.md#versions).

## Scala versions

* Every published module is built with Scala 3.9 LTS (`3.9.0`).
* A project on Scala 3.9 or newer can use the library. One on Scala 3.3 LTS cannot, because TASTy is not forward
  compatible. Scala 2 is not supported.
* The integration tests are compiled with Scala 3.10 against the library built by 3.9.

## Java versions

| Module | Needs |
| --- | --- |
| `errand4s-kyo` | JDK 25, because kyo publishes Java 25 class files |
| `errand4s-rapid` | JDK 17. JDK 21 or newer is better: rapid then runs on virtual threads, and before that every handler that waits holds a thread of a small pool |
| `errand4s-ox` | JDK 21, because ox runs on virtual threads |
| everything else | JDK 17 |

CI runs the tests on JDK 17, 21 and 25. Building the repository needs JDK 25.

## MongoDB versions

* MongoDB 6.0 or newer. `MongoErrands.create` refuses an older server with `UnsupportedMongoVersion`.
* The integration tests run against MongoDB 6.0 and 8.2, each as a standalone server and as a replica set of one node.
* Transactions need a replica set or a sharded cluster. Everything else works on a standalone server too.

## Release history

* `1.0.0`: the first stable release; the runtimes come from bridge4s. See the [changelog](CHANGELOG.md#100).
* `0.4.0`: a `take` claims its free slots at the same time, and a waiting Runner is woken by a signal;
  `Effect.await` is new and has a default. Binary compatible with `0.2.x` and `0.3.0`; see the
  [changelog](CHANGELOG.md#040).
* `0.3.0`: `enqueueAll` and `enqueueAllAuto`, which enqueue a list in one bulk write on MongoDB. Binary compatible
  with `0.2.x`; see the [changelog](CHANGELOG.md#030).
* `0.2.1`: a busy Runner wakes within a millisecond of a free slot, and a poll sends fewer commands. Binary compatible
  with `0.2.0`; see the [changelog](CHANGELOG.md#021).
* `0.2.0`: caller-chosen ids, per-errand timeout, lease, retention and key scope, `onDead`, `runDue`,
  `deadRetention`, `dropPayloadOnFinish`, labelled metrics and the options classes. It breaks `0.1.0`; see
  [Migration from 0.1.0](#migration-from-010) and the [changelog](CHANGELOG.md#020).
* `0.1.0` is the first release.
