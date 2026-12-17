# Compatibility

[← back to the README](README.md)

What the artifacts promise, and which versions of Scala, Java and MongoDB are supported.

* [What the artifacts promise](#what-the-artifacts-promise)
* [What the stored documents promise](#what-the-stored-documents-promise)
* [Scala versions](#scala-versions)
* [Java versions](#java-versions)
* [MongoDB versions](#mongodb-versions)
* [Release history](#release-history)

## What the artifacts promise

* `versionScheme := "semver-spec"` describes the contract of published artifacts.
* Binary compatibility is checked by [MiMa](https://github.com/lightbend/mima) where a baseline exists. `0.1.0` was
  the first baseline; `0.2.0` is an allowed 0.x breaking minor and becomes the next baseline.
* While the library is on `0.x`, a minor release may break binary or source compatibility. Every break is listed here
  with a migration section. From `1.0.0` onward, breaks wait for a major release.
* `errand4s-kyo` sits outside that promise while Kyo is on a release candidate (`1.0.0-RC7`).

## Migration from 0.1.0

* Drop the legacy `unique_key_active` index on every existing runs collection before starting 0.2.0; startup
  reports `IndexConflict` while it remains. 0.2 creates `unique_key_pending` and `unique_key_strict`.
* `Enqueued.AlreadyQueued` now has a second `runState` field. Match on the pattern or use `.state`/`.isNew`.
* `enqueue` parameters can be bundled in `EnqueueOptions`; `Runner.handleWith` accepts `HandlerOptions`;
  `MongoErrands.create(database, MongoErrandsConfig())` accepts the store settings. The old named-argument
  overloads remain, but adding future parameters will change them, so prefer the options classes.
* `RunnerEvent.Retried` and `Dead` gained an `errorClass` parameter and `ErrandLogRecord` the matching field.
* `MongoInstances` now explicitly prefers `BsonDocumentCodec` over `WireCodec`, then `BsonCodec`.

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
| everything else | JDK 17 |

CI runs the tests on JDK 17, 21 and 25. Building the repository needs JDK 25.

## MongoDB versions

* MongoDB 6.0 or newer. `MongoErrands.create` refuses an older server with `UnsupportedMongoVersion`.
* The integration tests run against MongoDB 6.0 and 8.2, each as a standalone server and as a replica set of one node.
* Transactions need a replica set or a sharded cluster. Everything else works on a standalone server too.

## Release history

* `0.1.0` is the first release.
