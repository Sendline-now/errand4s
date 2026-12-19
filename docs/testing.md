# Testing without a server

[← back to the README](../README.md) · [all guides](README.md)

`errand4s-testkit` contains a real second store implementation, a manual clock and a reusable conformance suite.
The in-memory store is not a mock returning canned answers: it implements leases, fencing tokens, attempts,
keys, transactions, schedules, dead letters, cancellation and TTL under the same `Errands` interface as Mongo.

```scala
libraryDependencies += "now.sendline" %% "errand4s-testkit" % "0.4.0" % Test
```

```scala
import java.time.Instant

import scala.concurrent.duration.*

import cats.effect.IO

import errand4s.*
import errand4s.runtime.cats.CatsInstances.given
import errand4s.testkit.{InMemoryErrands, ManualClock}
import errand4s.testkit.InMemoryInstances.given

val clock   = ManualClock(Instant.parse("2026-01-01T00:00:00Z"))
val errands = InMemoryErrands[IO, Any](clock) // Encoded = Any, identity codec
val errand  = Errand[String]("say-hello").retry(Backoff.fixed(10.seconds), attempts = 2)

for
  queued <- errands.enqueueAuto(errand("hello"))
  _      <- IO(clock.advance(1.second))
  taken  <- errands.take(10, Set("say-hello"), WorkerId("test-worker"), 30.seconds, includeExpired = false)
  _      <- errands.finish(taken.head)
yield queued.id
```

* [`InMemoryErrands`](#inmemoryerrands)
* [`ManualClock`](#manualclock)
* [A real codec: `Encoded` is a type parameter](#a-real-codec-encoded-is-a-type-parameter)
* [Transactions in memory](#transactions-in-memory)
* [The shared conformance suite](#the-shared-conformance-suite)
* [Integration tests against MongoDB](#integration-tests-against-mongodb)

## `InMemoryErrands`

```scala
InMemoryErrands[F, E](
  clock: ManualClock = ManualClock(),
  keyScope: KeyScope = KeyScope.Pending,
  retention: FiniteDuration = 7.days,
  deadRetention: Option[FiniteDuration] = None,
  dropPayloadOnFinish: Boolean = false,
)
```

It is an `Errands[F, InMemoryTx[E]]` with `type Encoded = E`. Its locks make each `take`, `extend`, `finish`,
`fail`, `returnNow`, `cancel`, `retryDead`, `reap` and `enqueue` atomic in the same sense as the Mongo
compare-and-sets. Its `now` reads `clock`. Its methods need `using Effect[F]` and (for enqueue/schedule) the
usual `Codec[A, E]`; `enqueueAuto`/`scheduleAuto`/`unscheduleAuto` are the explicit non-transactional methods. The
plain `enqueue` needs a `TxContext[InMemoryTx[E]]`, which exists only from a transaction's `Option[InMemoryTx[E]]`.

What it implements: pending/running/done/dead/cancelled states, attempts at claim, lease expiry and reclaim,
fencing tokens with `Late`, `returnNow` returning the attempt, both key scopes, keys releasing on terminal
states, dead letters with cursor ordering, retry/cancel/inspect, stats, schedules with `Cron`/`Every`,
`Missed` and grace, `unschedule`, deterministic occurrence ids, pending windows and `nextAt` cursor. TTL expiry
is represented by setting `expiresAt`; the in-memory store does not have a background TTL monitor, so documents
are not physically removed on the clock moving. Assert `expiresAt`/dead retention through `inspect` and
`deadLetters` or write tests against the states; do not expect deletion.

There is no streaming and no thread pool in the store: it is a deterministic model for logic. What it does not
simulate is documented here rather than left to surprise: Mongo index plans, write concern, replica-set
transactions, server clocks and change streams need [the integration suite](#integration-tests-against-mongodb).

## `ManualClock`

`ManualClock(initial)` holds an `Instant`. `now` reads it; `advance(duration)` and `set(instant)` move it. Time
never moves on its own unless the test calls one. Runner sleeps use the runtime's real `Effect.sleep`; the store's
eligibility and lease decisions use the clock. In tests either use a short `pollEvery` (milliseconds) and
`IO.sleep`, or drive the store directly and advance the clock between calls. `ManualClock.Epoch` is
`2026-01-01T00:00:00Z`.

For a deterministic test prefer `runner.runDue` over starting `runner.run` in the background: it advances schedules,
claims only what is due, waits for the handlers and returns how many claims it made. Advance `ManualClock` between
calls for delayed or retry work; `runDue` itself never sleeps for `pollEvery`. It stops after 10,000 claims, or after
`runDue(maxClaims)`, so a handler that enqueues its own errand cannot keep a test running forever.

`Effect.randomDouble` supplies jitter; tests that need deterministic retry delays can supply a runtime whose
`randomDouble` returns a fixed value or call `Backoff.delayFor(attempt, random)` directly.

## A real codec: `Encoded` is a type parameter

`Encoded = Any` with `InMemoryInstances.identityCodec` is the convenient default: `encode` returns the value and
`decode` returns it unchanged. It does not exercise a codec. Because `InMemoryErrands[F, E]` is parameterised by
`E`, a test can pick a real encoding and supply a real `Codec[A, E]`:

```scala
final case class Invoice(id: String)
val codec: Codec[Invoice, String] = ... // your JSON/BSON codec, or a hand-written Codec

val stringEncoded = InMemoryErrands[IO, String](clock)
given Codec[Invoice, String] = codec

val mongoEncoded = InMemoryErrands[IO, BsonValue](clock) // with MongoInstances.given, the same codec as Mongo
```

For code that only needs a BSON-encoding store, use the alias
`type BsonErrands[F[*], Tx] = Errands[F, Tx] { type Encoded = BsonValue }`: both a `MongoErrands` and an
`InMemoryErrands[IO, BsonValue]` conform, so the same production service can be tested without a server.

Then `enqueue` really calls `encode`, `take` returns the encoded value, and `Runner.handle` really calls `decode`.
A codec that rejects a value fails the enqueue with `CodecException`; a decode failure dead-letters the run with
`FailureKind.Decode`. That lets you test codec failures without a server. Only `Codec.id`-like tests should use
`Encoded = Any`.

`InMemoryInstances.given` has:

```scala
given identityCodec[A]: Codec[A, Any]
```

Import it only when using `Encoded = Any`. For `E = String`/`BsonValue` import or define the matching codec.

## Transactions in memory

`InMemoryErrands` has a transaction helper with the same `Option[Tx]` context shape as mongo4s's
`client.withTransaction`:

```scala
errands.withTransaction {
  errands.enqueue(errand("one")) *> errands.enqueue(errand("two"))
}
```

The body receives a given `Option[InMemoryTx[E]]`; `TxContext.inTx` picks it up, so `enqueue`/`schedule` join
the transaction without another argument. A successful body commits its staged maps; a thrown error or
cancellation discards them. Commit merges only the run and schedule records the transaction changed against the
snapshot it started from; an enqueue done concurrently outside the transaction is not erased. It is intended
for single-test isolation, not as a high-concurrency transaction engine. It is enough to test the shape of an
outbox body (both writes succeed together or neither does) without a database. `it`'s `MongoErrandsItSpec`
covers the real replica-set `client.withTransaction` commit and rollback.

## The shared conformance suite

`ConformanceSuite[F[*], Tx, A]` in `errand4s-testkit` is the common set of store checks. It does not know Mongo
or the in-memory implementation:

```scala
def check[F[*], Tx, A](
    errands: Errands[F, Tx],
    advance: FiniteDuration => F[Unit],
    payloads: List[A],
    codec: Codec[A, errands.Encoded],
    lease: FiniteDuration = 100.millis,
    keyScope: KeyScope = KeyScope.Pending,
    retention: FiniteDuration = 7.days,
    deadRetention: Option[FiniteDuration] = None,
    dropPayloadOnFinish: Boolean = false,
)(using Effect[F], TxContext[Tx]): F[List[String]] =
  ConformanceSuite(errands, advance, payloads, codec, lease, keyScope, retention, deadRetention, dropPayloadOnFinish).run
```

`keyScope`, `retention`, `deadRetention` and `dropPayloadOnFinish` tell the suite how the store was configured, so
it knows what to expect.

`advance` is how the suite moves time: `duration => F.delay(clock.advance(duration))` for the in-memory store,
`F.sleep` for a real database. The result is the list of failed check descriptions; an empty list is success.
The suite has 40 named checks: claim increments attempts/token, finish marks done, `after` delays eligibility,
lease reclaim increments the token and rejects the old owner, finish after expiry without reclaim, duplicate
pending keys, strict vs pending-only running keys, key release after finish/cancel, cancel pending/running and
its token, retry delay, permanent failure, finish twice, `retryDead`, `KeyConflict`, dead-letter filtering and
paging, unknown kinds, reap as abandoned, `actionable` with and without expired leases, stats, the rule that a keyed failure or return yields to a newer pending run, a schedule lifecycle, unknown ids, `findByKey`, pending/running lists,
schedule listing, per-kind stats and `retryAllDead`; caller-chosen ids, alone and with a key that another run holds;
the expiry of finished, cancelled and dead runs under `retention`, an errand's `withRetention` and `deadRetention`,
also for the runs of a schedule; `dropPayloadOnFinish`; a strict errand beside a pending-only one; `statsByKind`
per kind, without kinds that have only finished runs; and `runDue` on the store. The testkit's own tests add real-codec encode/decode, DST and missed-policy vectors. A new
store should pass the shared suite and then its own backend-specific tests.

## Integration tests against MongoDB

`it` starts MongoDB in Docker with Testcontainers, one standalone server and one replica set.
`ERRAND4S_MONGO_IMAGE` picks the image, `mongo:8.2` by default.

```bash
sbt "it/testOnly *"
```

`ConformanceSuite` runs there on both servers, in both key scopes and with a short retention, `deadRetention` and
`dropPayloadOnFinish`. `MongoErrandsItSpec` also races fifty enqueues of one id against a worker, replaces the 0.1
`unique_key_active` index, and reads the raw documents that `deadRetention` and `dropPayloadOnFinish` write.
`MongoGuaranteesItSpec` checks what only a real server can show: that a worker cannot claim a run a transaction has
touched, whether it was enqueued again by key or by id, that a failed claim does not lose the ones before it, and
that `findByKey` uses its index. `TxContextCompileSpec` holds the code that must not compile.

The `it` module compiles on the next Scala version (`3.10`) against the library compiled by 3.9, so macro/inline behaviour seen by newer compilers is exercised. The JMH benchmarks are
in `benchmarks` and `benchmarks/client`; they are not pass/fail tests. [BENCHMARKS.md](../BENCHMARKS.md) shows how to run them.
