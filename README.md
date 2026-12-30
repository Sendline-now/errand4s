<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="logos/errand4s-dark.svg">
    <img src="logos/errand4s-light.svg" alt="errand4s" height="96">
  </picture>
</p>

# errand4s

Durable jobs and a transactional outbox for `Scala 3` on `MongoDB`. It works with `cats-effect`, `ZIO`, `Kyo`,
`rapid` or `ox`, and the payload type and the handler type are checked by the compiler.

[![CI](https://github.com/sendline-now/errand4s/actions/workflows/ci.yml/badge.svg)](https://github.com/sendline-now/errand4s/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/now.sendline/errand4s-core_3?color=blue)](https://central.sonatype.com/search?q=errand4s)
[![Scala 3](https://img.shields.io/badge/Scala-3-blue)](https://www.scala-lang.org/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://www.apache.org/licenses/LICENSE-2.0)

If errand4s saves you time, a ⭐ on GitHub helps other Scala developers find it.

**The guarantee is at least once.** A handler may run more than once, for example if the process dies after the
work and before the done write. Every run has a stable `id`; pass it to the outside world as the idempotency key.
There is no exactly-once mode.

`errand4s` wraps `mongo4s` for the store and keeps the runtime separate: `errand4s-core` depends on neither Mongo
nor an effect library.

## What you get

* **Outbox and jobs through one mechanism.** `errands.enqueue` writes one job document. Inside
  `client.withTransaction` it commits or rolls back with your data; `enqueueAuto` explicitly commits on its own. There is no relay
  collection and no second write.
* **Typed payloads and handlers.** `Errand[Letter]("send-letter")` called with a `Letter` produces a
  `Submission[Letter]`; the handler receives `Run[Letter]`. A mismatch does not compile.
* **Five runtimes, one API.** `cats-effect`, `ZIO`, `Kyo`, `rapid` and `ox`. You get your runtime's own effect and
  resource types, and the errand calls are the same on all five.
* **Leases with fencing tokens.** The lease lives in the job document, time is the MongoDB server's clock, the
  Runner renews the lease while the handler runs and a new claim increments a token. A late finisher is rejected
  after a reclaim; a lone finisher is still accepted after expiry if nobody reclaimed it.
* **Attempts counted at claim.** A task that takes the process down consumes its attempts and ends up dead.
  A graceful stop gives the attempt back.
* **Retries.** Exponential or fixed backoff with bounded jitter; retry policy is snapshotted in the run document.
  A `Permanent` error or an undecodable payload goes straight to dead.
* **Schedules.** `Cron` in an explicitly required zone with a documented DST policy, and `Every(interval)` on
  elapsed time for frequent jobs. Missed runs are `Skip | Once | All`, with `Once` as default.
* **Keys.** By default a key is unique only among pending runs, so an edit that arrives while the old run
  executes still queues a fresh run. The strict pending-and-running scope is a store setting or a setting of one
  errand. A caller-chosen id makes an enqueue idempotent: the same id is queued once.
* **Operations.** List dead letters, retry one, cancel a run, inspect a run and read queue stats.
  `findByKey`, `pending`, `running`, `schedules`, `statsByKind` and `retryAllDead` cover the common operator questions.
* **Small surfaces for the two sides.** `ErrandPosting[F, Tx]` exposes only posting/scheduling, while
  `ErrandExecution[F]` exposes the worker and operator side; `Errands` extends both. `Runner` needs only
  `ErrandExecution`. `RunId`, `ScheduleId` and `WorkerId` are opaque; `Inspected.state` is a `RunState` enum.
* **Unit tests without a server.** `InMemoryErrands` is a real second implementation with manual clock,
  transactions, both key scopes, schedules and a shared `ConformanceSuite`.
* **Observation without leaking payloads.** metrics4s definitions, a generated Grafana dashboard and a logging4s
  helper. Oldest-ready-age is the main alerting gauge.
* **A handler deadline and a local wake-up.** `Runner.withHandlerTimeout` turns a stuck handler into a retryable
  failure, and `enqueueAuto` wakes the Runners of the same process at once instead of leaving the run to the next poll.

## Quick start

Add the Mongo store and the MongoDB client of your runtime. This example uses `cats-effect`:

```scala
libraryDependencies ++= Seq(
  "now.sendline" %% "errand4s-mongo4s" % "1.1.0",
  "now.sendline" %% "mongo4s-cats"     % "8.0.1", // the MongoDB client for the same runtime
)
```

Start a throwaway MongoDB on `localhost:27017`:

```bash
docker run --rm -p 127.0.0.1:27017:27017 mongo:8.2
```

A complete application:

```scala
import scala.concurrent.duration.*

import cats.effect.{IO, IOApp}
import mongo4s.bson.direct.WireCodec
import mongo4s.cats.{CatsStream, MongoClientResource}

import errand4s.*
import errand4s.mongo.MongoErrands

import mongo4s.cats.CatsInstances.given
import errand4s.mongo.MongoInstances.given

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

`errand4s` needs Scala 3.9 or newer, JDK 17 or newer (JDK 25 for `errand4s-kyo`) and MongoDB 6.0 or newer.
[Getting started](docs/getting-started.md) explains each line and the three `given` imports. Transactions,
schedules and testing each have a guide under [Documentation](#documentation).

## A short tour

The snippets continue the quick start: `errands` is the store and `sendLetter` is the errand. Imports are left
out; [Getting started](docs/getting-started.md#where-things-live) lists the packages.

### Transactions

```scala
client.withTransaction {
  results.insertOne(result) *> errands.enqueue(sendLetter(letter))
}
```

Both writes join the transaction without a session argument. The `Tx` type parameter and `TxContext` make it
impossible to forget the transaction in a helper that is generic over `Tx`. Transactions need a replica set or
a sharded cluster; everything else also works on a standalone server. More in [Transactions](docs/transactions.md).

### Keys

```scala
errands.enqueueAuto(refreshFeed(feed), after = 1.hour, key = s"feed:${feed.id}")
```

By default a second enqueue with the same errand name and key returns the existing pending run instead of adding
another one. A running run does not block a fresh pending run, so edits arriving while the handler works are not
lost. `KeyScope.PendingAndRunning` is the strict mode. An id of your own, as in
`errands.enqueueAuto(sendLetter(letter), id = RunId(s"letter:${letter.id}"))`, is queued once however often it is
enqueued, and the answer tells the state of the existing run. More in [Keys](docs/keys.md).

### Many at once

```scala
errands.enqueueAllAuto(letters.map(sendLetter(_)))
errands.enqueueAllAuto(feeds.map(feed => refreshFeed(feed) -> EnqueueOptions.default.withKey(s"feed:${feed.id}")))
```

`enqueueAll` and `enqueueAllAuto` take a list and answer one `Enqueued` for each entry, in the same order. On MongoDB
the entries without a key or an id are one `insertMany`, and the others one bulk write; keys and ids work as they do
one at a time. Inside `client.withTransaction`, `enqueueAll` joins the transaction. More in
[Keys](docs/keys.md#many-at-once).

### Retries and handlers

```scala
Runner(errands)
  .handle(sendLetter)(run => mailer.send(run.payload, idempotencyKey = run.id))
  .handle(refreshFeed, concurrent = 2)(run => refresh(run.payload))
  .run
```

A handler returns `F[Unit]`; a normal return is done, an error follows the retry policy and `Permanent(cause)`
goes straight to dead. Attempts are counted when the run is claimed. More in
[Errands and retries](docs/errands.md) and [Runner](docs/runner.md).

### Schedules

```scala
errands.scheduleUnitAuto(digest, Cron("0 9 * * *", ZoneId.of("Asia/Qyzylorda")))
errands.scheduleUnitAuto(digest, Every(5.minutes), missed = Missed.Once, id = Some(ScheduleId("digest-every-five")))
errands.unscheduleAuto(ScheduleId("digest-every-five"))
```

One occurrence of a schedule runs once across every copy: occurrence ids are deterministic. `Cron` has explicit
DST rules for the spring gap and the autumn overlap; `Every` counts elapsed time. More in
[Schedules](docs/schedules.md).

### Dead letters and operations

```scala
for
  dead <- errands.deadLetters(by = Some("send-letter"), limit = 20, after = None)
  _    <- errands.retryDead(dead.head.id)
  _    <- errands.cancel(dead.last.id)
  stats <- errands.stats
yield (dead, stats)
```

Dead runs stay unless the store sets `deadRetention`; done and cancelled runs expire after seven days, or after the
errand's `withRetention`. More in [Operations](docs/operations.md).

### Tests without a server

`errand4s-testkit` has a real in-memory store, a manual clock and a shared conformance suite:

```scala
libraryDependencies += "now.sendline" %% "errand4s-testkit" % "1.1.0" % Test

val errands = InMemoryErrands[IO, Any](ManualClock())
```

[Testing](docs/testing.md) lists what it simulates and how to use a real codec with it.

## Choose a runtime

| Module | Effect | Import |
| --- | --- | --- |
| `errand4s-cats` | any `F` with `cats.effect.kernel.Async` | `errand4s.runtime.cats.CatsInstances.given` |
| `errand4s-zio` | `zio.Task` | `errand4s.runtime.zio.ZioInstances.given` |
| `errand4s-kyo` | `A < (Async & Abort[Throwable])` | `errand4s.runtime.kyo.KyoInstances.given` |
| `errand4s-rapid` | `rapid.Task` | `errand4s.runtime.rapid.RapidInstances.given` |
| `errand4s-ox` | `Direct[A]`, which is `Ox ?=> A` | `errand4s.runtime.ox.OxInstances.given` |

A Mongo application does not need these modules: the instances of mongo4s for the same runtime, such as
`mongo4s.cats.CatsInstances.given`, serve both libraries. To change runtime, swap the module and the import. See
[Runtimes](docs/runtimes.md).

## Choose a codec

| Codec | How you write it | Notes |
| --- | --- | --- |
| `WireCodec` (mongo4s) | `derives WireCodec` | the default; no third-party dependency |
| `BsonDocumentCodec` | medeia, zio-bson, calypso or hand-written | bridged to `Codec[A, BsonValue]` |
| `BsonCodec` | hand-written encoder/decoder over `BsonValue` | for values that are not documents |

`import errand4s.mongo.MongoInstances.given` supplies the bridges. The payload is stored as an opaque `BsonValue`;
it is never indexed and never logged. More in [MongoDB](docs/mongodb.md#payload-codecs).

## Benchmarks

On MongoDB, a one-node replica set on the same machine, with a handler that does nothing. Lower is better:

<!-- report:headline -->

| On MongoDB | Plain driver | **errand4s** | JobRunr |
| --- | ---: | ---: | ---: |
| Enqueue one job | 1.09 ms | 1.57 ms | 1.74 ms |
| Run 1,000 jobs, 8 slots | 474 ms | 782 ms | 948 ms |
| From enqueue to the handler, median | — | 0.01 s | 2.57 s |

<!-- /report -->

errand4s starts a job sooner than JobRunr and runs 1,000 jobs faster, with one slot and with 8. Enqueueing one job
costs the two about the same. JobRunr is ahead on a hundred jobs at once, 3.3 ms against 4.1 ms in one `enqueueAll`,
and on a key that is already queued. Most of the time is the database.

[BENCHMARKS.md](BENCHMARKS.md) has the other operations, the time from an enqueue to the handler, two errands in one
Runner, the in-memory store, the codecs, the four runtimes and how to run it yourself.

## Documentation

| Guide | What it covers |
| --- | --- |
| [Getting started](docs/getting-started.md) | installing, the quick start line by line, other runtimes and codecs |
| [Coming from JobRunr](docs/coming-from-jobrunr.md) | both libraries in one service, jobs that are already queued, what behaves differently |
| [Errands and retries](docs/errands.md) | defining an errand, `Run`, states, attempts, backoff, `Permanent` |
| [Runner](docs/runner.md) | handlers, concurrency, polling and reclaim, lease renewal, graceful shutdown, unknown kinds |
| [Transactions](docs/transactions.md) | `withTransaction`, `TxContext`, retries of the body, standalone MongoDB |
| [Schedules](docs/schedules.md) | `Cron`, `Every`, missed runs, DST, occurrence ids, the window protocol |
| [Keys](docs/keys.md) | pending-only vs pending-and-running key scope |
| [Operations](docs/operations.md) | dead letters, retry, cancel, inspect, stats |
| [MongoDB](docs/mongodb.md) | documents, indexes, atomic operations, server time and `$literal`, measured plans, versions |
| [Testing](docs/testing.md) | `InMemoryErrands`, `ManualClock`, real-codec mode, `ConformanceSuite`, integration tests |
| [Runtimes](docs/runtimes.md) | the five runtimes, the two effect imports, writing a runtime |
| [Observability](docs/observability.md) | metrics, the Grafana dashboard, logging without payloads |
| [Errors](docs/errors.md) | `Late`, `Change`, `Permanent`, `CodecException`, Mongo store errors |

Runnable applications are in [examples/](examples/src/main/scala/errand4s/examples). Other documents:
[CHANGELOG.md](CHANGELOG.md), [COMPATIBILITY.md](COMPATIBILITY.md), [DESIGN.md](DESIGN.md),
[BENCHMARKS.md](BENCHMARKS.md) and [ROADMAP.md](ROADMAP.md).

## Modules

Published for `Scala 3.9` under `now.sendline`:

```scala
"now.sendline" %% "errand4s-<module>" % "1.1.0"
```

| | Module | Notes |
| --- | --- | --- |
| core | `errand4s-core` | `Errand`, `Submission`, `Run`, `Backoff`, `Cron`/`Every`, `Missed`, `Errands`, `Runner`, `Effect`, `Codec`, `TxContext`; no Mongo and no effect library |
| mongo | `errand4s-mongo4s` | `MongoErrands` and `MongoInstances`: documents, indexes, transactions, schedules, codec bridge |
| runtime | `errand4s-cats` | `cats-effect 3` |
| | `errand4s-zio` | ZIO 2 |
| | `errand4s-kyo` | kyo 1.0.0-RC7; needs JDK 25 |
| | `errand4s-rapid` | rapid |
| | `errand4s-ox` | ox; needs JDK 21 |
| testkit | `errand4s-testkit` | `InMemoryErrands`, `ManualClock`, `InMemoryInstances`, `ConformanceSuite` |
| integrations | `errand4s-metrics4s` | metric definitions, `ErrandMetrics`, scrape-time `ErrandGauges` |
| | `errand4s-metrics4s-grafana` | `ErrandDashboard`, built from the same definitions |
| | `errand4s-logging4s` | `ErrandLogging` over an existing logging4s logger |
| dev | `it`, `examples`, `benchmarks` | integration tests on real MongoDB, runnable apps, JMH benchmarks |

```mermaid
flowchart LR
    app["your application"] --> mongo
    app --> core

    subgraph core["errand4s-core"]
        E["Errand[A] · Submission[A] · Run[A]"]
        R["Runner · Backoff · Cron/Every · Errands[F, Tx]"]
    end
    mongo["errand4s-mongo4s<br/>MongoErrands[F, S]"] -->|"given Codec, TxContext"| core
    mongo --> mongo4s["mongo4s-core + driver"]
    RT["runtime<br/>cats-effect · ZIO · Kyo · rapid · ox"] -->|"given Effect[F]"| core
    TK["errand4s-testkit"] -->|"in-memory Errands"| core
    INT["metrics4s · grafana · logging4s"] -->|"optional integrations"| core
```

**Scala.** Every module is built with the same Scala version, `3.9`, and is usable from newer compilers. `it`
compiles on the next Scala version against the library built by 3.9.

**Java.** Published class files target Java 17. `errand4s-kyo` needs JDK 25, because kyo ships Java 25 class files,
`errand4s-ox` needs JDK 21, and `errand4s-rapid` is better off on JDK 21 or newer, where rapid runs on virtual threads. Building the project needs JDK 25.

**MongoDB.** The store needs MongoDB 6.0 or newer. The integration tests run against 6.0 and 8.2, each as a standalone
server and as a replica set.

The versions and what the artifacts promise are in [COMPATIBILITY.md](COMPATIBILITY.md), what changed is in
[CHANGELOG.md](CHANGELOG.md), and what is missing is in [ROADMAP.md](ROADMAP.md).

## Design notes

Four decisions shape the library. The reasons, and what was rejected, are in [DESIGN.md](DESIGN.md).

* **At least once, stated first.** The stable run id is the idempotency key.
* **Attempts are counted when a run is claimed**, not when it fails, so a task that takes the process down cannot come
  back forever.
* **The transaction is a type parameter.** A helper that forgets it does not compile, instead of writing the job outside
  the transaction.
* **The indexes of the queue hold live work only.** With a million finished runs in the collection, a claim examines one
  index key.

## Limitations

* No exactly-once, no broker, no web UI, no chains/workflows/batches/priorities, no ordering guarantee.
* `concurrent = n` is per Runner, not cluster-wide.
* A run enqueued by another process, or in a transaction, is found by the next poll. There is no change stream.
* Cron does not implement `@daily`-style aliases, wrap-around ranges (`FRI-MON`), or `L`/`W`/`#` day syntax.
* Metrics are unlabelled (no per-errand label).
* If every copy dies in the middle of advancing a schedule and none comes back within the retention period, an occurrence
  may run again. See [Schedules](docs/schedules.md#caveats).

## How it compares

* **[JobRunr](https://www.jobrunr.io)** is a mature Java scheduler that supports MongoDB among many stores and comes with
  a dashboard. Its jobs are Java lambdas, stored as class and method names, and joining the application's transaction is a
  feature of JobRunr Pro for SQL stores. In `errand4s` a job is a name you choose with a typed payload, and it joins a
  MongoDB transaction. To move from it, read [Coming from JobRunr](docs/coming-from-jobrunr.md).
* **[Ratchet](https://github.com/ratchet-run/ratchet)** is a Java scheduler for Jakarta EE, Spring Boot, Quarkus and
  Micronaut, with MongoDB among its stores. Its MongoDB store needs a replica set. `errand4s` needs one only for
  transactions, and fits cats-effect, ZIO, Kyo, rapid and ox.
* **[db-scheduler](https://github.com/kagkarlsson/db-scheduler)** is a small Java scheduler for relational databases. If
  your data is in one, start there.

## Adopters

* [Sendline](https://sendline.now)

Using errand4s in production? Open a pull request adding your company to this list.

## Contributing

Bug reports and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md). This project follows the
[Contributor Covenant](CODE_OF_CONDUCT.md). Report security issues as [SECURITY.md](SECURITY.md) says, not in a public
issue.

## License

Apache 2.0 — see [LICENSE](LICENSE).
