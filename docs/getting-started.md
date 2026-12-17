# Getting started

[← back to the README](../README.md) · [all guides](README.md)

This guide installs `errand4s`, walks through the quick start and shows how to change the runtime or the codec.
The reasons behind the design are in [DESIGN.md](../DESIGN.md).

## Install

Pick one runtime module, the Mongo store, and the mongo4s client for the same runtime:

```scala
libraryDependencies ++= Seq(
  "now.sendline" %% "errand4s-cats"    % "0.2.0",
  "now.sendline" %% "errand4s-mongo4s"   % "0.2.0",
  "now.sendline" %% "mongo4s-cats"     % "7.1.0",
  "now.sendline" %% "errand4s-testkit" % "0.2.0" % Test, // optional: the in-memory store
)
```

| Runtime | Modules |
| --- | --- |
| cats-effect | `errand4s-cats`, `mongo4s-cats` |
| ZIO | `errand4s-zio`, `mongo4s-zio` |
| Kyo | `errand4s-kyo`, `mongo4s-kyo` |
| rapid | `errand4s-rapid`, `mongo4s-rapid` |

A runtime module brings `errand4s-core`. `errand4s-mongo4s` brings the core of mongo4s and the official MongoDB driver, but not the client for a runtime. The
[module table](../README.md#modules) lists every artifact and what it is for.

Requirements: Scala 3.9 or newer, JDK 17 or newer (JDK 25 for `errand4s-kyo`) and MongoDB **6.0+** for the
Mongo store. The partial unique index uses `$in` in its partial filter, which MongoDB added in 6.0. `MongoErrands.create` checks the version of the server and fails with `UnsupportedMongoVersion` rather than
letting a 5.x server reject an index later.

## The quick start, line by line

The complete program is below. It expects MongoDB on `localhost:27017`; this starts one:

```bash
docker run --rm -p 127.0.0.1:27017:27017 mongo:8.2
```

```scala
import scala.concurrent.duration.*

import cats.effect.{IO, IOApp}
import mongo4s.bson.direct.WireCodec
import mongo4s.cats.{CatsStream, MongoClientResource}

import errand4s.*
import errand4s.mongo.MongoErrands

import mongo4s.cats.CatsInstances.given
import errand4s.mongo.MongoInstances.given
import errand4s.runtime.cats.CatsInstances.given

final case class Letter(to: String, template: String) derives WireCodec

object Main extends IOApp.Simple:
  val sendLetter = Errand[Letter]("send-letter")
    .retry(Backoff.exponential(1.minute, max = 6.hours), attempts = 8)

  def run: IO[Unit] =
    MongoClientResource.fromConnectionString[IO]("mongodb://localhost:27017").use { client =>
      client.getDatabase("mail").flatMap { database =>
        MongoErrands.create[IO, CatsStream[IO]](database).flatMap { errands =>
          val runner = Runner(errands)
            .handle(sendLetter)(run => IO.println(s"sending ${run.payload.to} key=${run.id}"))
            .pollEvery(1.second)
          for
            _ <- errands.enqueueAuto(sendLetter(Letter("alice@example.com", "welcome")))
            running <- runner.run.start
            _ <- IO.sleep(10.seconds)
            _ <- running.cancel
          yield ()
        }
      }
    }
```

What each part does:

* `Errand[Letter]("send-letter")` is a typed job definition. The name is a stable string, not a class name:
  renaming a Scala type or moving a handler is safe. Calling `sendLetter(letter)` produces a `Submission[Letter]`.
* `.retry(Backoff.exponential(...), attempts = 8)` sets the retry snapshot stored with each run. An attempt is
  counted when the run is claimed, not when it fails.
* `MongoClientResource.fromConnectionString` gives a `cats.effect.Resource`, so the mongo4s client is closed when
  `use` ends. The client and its `CatsStream[IO]` come from mongo4s; `errand4s` does not wrap them again.
* `MongoErrands.create[IO, CatsStream[IO]](database)` checks the server version and replica-set capability, creates
  the indexes (or verifies their names) and returns the `Errands[IO, ClientSession]` store. Its `Encoded` type is
  `org.bson.BsonValue`.
* `errands.enqueueAuto(sendLetter(Letter(...)))` encodes the payload with the mongo4s `WireCodec` bridged behind
  core's `Codec[A, BsonValue]`. `enqueueAuto` is the explicit auto-commit method; `enqueue` inside `client.withTransaction` joins
  the session (see [Transactions](transactions.md)).
* `.handle(sendLetter)(...)` ties the payload type to the handler type: the handler receives `Run[Letter]`.
  `Run.id` is stable across retries and is the idempotency key to pass to the mailer. A normal return means done.
* `.pollEvery(1.second)` is the idle poll interval with jitter. The Runner also reclaims expired leases every
  `reclaimEvery` (30 seconds by default) and advances due schedules.
* `runner.run` returns `F[Unit]` and runs until its effect is cancelled. Cancellation performs the graceful stop:
  stop claiming, wait `shutdownGrace` for running handlers, cancel the rest and put their runs back into the queue.

### The three imports

A Mongo application imports three sets on purpose:

| Import | Supplies |
| --- | --- |
| `errand4s.runtime.cats.CatsInstances.given` | `errand4s.Effect[IO]`: sequencing, `race`, `start`/`Fiber` and finalizers for core and the Runner |
| `mongo4s.cats.CatsInstances.given` | mongo4s's `Effect[IO]` and `RsBridge[IO, CatsStream[IO]]` for the Mongo client and the store's driver calls |
| `errand4s.mongo.MongoInstances.given` | the `WireCodec`/`BsonDocumentCodec`/`BsonCodec` bridge to `Codec[A, BsonValue]`; it supplies no implicit `TxContext` |

`errand4s` has its own `Effect` because the Runner must start and cancel individual handler tasks, not only race
two effects.
For the in-memory testkit only `errand4s.runtime.cats.CatsInstances.given` is needed. See [Runtimes](runtimes.md).

`WireCodec` is mongo4s's own codec (derived, no third-party dependency). A `BsonDocumentCodec[A]` (medeia,
zio-bson, calypso) or a `BsonCodec[A]` works through the same import; a type can have both a document codec and a
wire codec, so do not import two bridges that both apply to it. See [MongoDB](mongodb.md#payload-codecs).

## Where things live

| Package | What is there |
| --- | --- |
| `errand4s` | `Errand`, `Submission`, `Run`, `Retry`, `Backoff`, `Cron`, `Every`, `Missed`, `ErrandPosting` (write side), `ErrandExecution` (worker/operator side), `Errands` (both), `Runner`, `Effect`, `Fiber`, `Codec`, `TxContext`, `RunId`/`ScheduleId`/`WorkerId`, `RunState` |
| `errand4s.mongo` | `MongoErrands`, `MongoInstances`, `UnsupportedMongoVersion`, `TransactionsUnavailable`, `IndexConflict` |
| `errand4s.runtime.cats`, `errand4s.runtime.zio`, `errand4s.runtime.kyo`, `errand4s.runtime.rapid` | runtime `Effect` instances |
| `errand4s.testkit` | `InMemoryErrands`, `InMemoryTx`, `ManualClock`, `InMemoryInstances`, `ConformanceSuite` |
| `errand4s.metrics` | `ErrandMetricDefinitions`, `ErrandMetrics`, `ErrandGauges` |
| `errand4s.grafana` | `ErrandDashboard` |
| `errand4s.logging` | `ErrandLogging`, `ErrandLogRecord` |

## Other runtimes

The same store and Runner work on ZIO, Kyo and rapid; only the runtime imports and the client acquisition change.
`MongoErrands.create` still takes the mongo4s instance for that runtime and `errand4s`'s instance for core. See
[Runtimes](runtimes.md) for the exact imports and the `Effect` members.

To test without a server, `errand4s-testkit` has a real in-memory store. See [Testing](testing.md).

## Next

* [Errands and retries](errands.md): policies, states, attempts and permanent failures.
* [Runner](runner.md): concurrency, leases, graceful shutdown and unknown kinds.
* [Schedules](schedules.md): cron in a zone, `Every(interval)` and the DST policy.
* [Transactions](transactions.md): enqueue with your data on a replica set.
