# Transactions

[← back to the README](../README.md) · [all guides](README.md)

`errands.enqueue` inside mongo4s's `client.withTransaction` writes the job in the same transaction as the
application's data. It commits or rolls back with that data; there is no relay collection and no second write.

```scala
import cats.effect.IO

client.withTransaction {
  results.insertOne(result) *> errands.enqueue(sendLetter(letter))
}
```

`errands` is `MongoErrands[IO, CatsStream[IO]]`, which extends `Errands[IO, ClientSession]`. `withTransaction`
provides `Option[ClientSession]` inside its body; `enqueue` derives a `TxContext[ClientSession]` from that given
and joins the session with no extra argument. **Outside a transaction, use `enqueueAuto` (or `scheduleAuto` /
`unscheduleAuto`): there is no implicit auto-commit.** The plain methods need a `TxContext`, which is built only
from an `Option[Tx]`. Passing `using TxContext.none` explicitly is the other accepted spelling.

* [Install and imports](#install-and-imports)
* [`TxContext` and the silent-auto-commit trap](#txcontext-and-the-silent-auto-commit-trap)
* [Commit, rollback and cancellation](#commit-rollback-and-cancellation)
* [Retries of the body](#retries-of-the-body)
* [Side effects must stay outside](#side-effects-must-stay-outside)
* [Standalone MongoDB](#standalone-mongodb)
* [Schedules and transactions](#schedules-and-transactions)

## Install and imports

```scala
import errand4s.mongo.MongoInstances.given // codec bridges; no TxContext is exported
```

`TxContext` has exactly two constructors: the given `TxContext.inTx[Tx]` derived from a given `Option[Tx]`
(provided by `withTransaction`), and the explicit value `TxContext.none[Tx]`. `errand4s` deliberately exports no
auto-commit `given`: a helper declared outside a transaction cannot silently write outside the caller's
transaction. The `Errands` interface has explicit convenience methods `enqueueAuto`, `scheduleAuto` and
`unscheduleAuto` which pass `TxContext.none` inside the same call. They are the only non-transactional writes.

## `TxContext` and the silent-auto-commit trap

A transaction passed as `using Option[ClientSession] = None` has a trap. A helper that is generic over the store no
longer knows the session's type, the compiler takes the default, and the job is written **outside** the transaction
without a warning. For an outbox that is the worst bug there is.

So `Tx` is a type parameter of the store, and the write methods ask for a `TxContext[Tx]` that has no default. This
helper does not compile, even with an `Option[ClientSession]` in scope:

```scala
def helper[Tx](errands: Errands[IO, Tx], errand: Errand[Int])(using
    Effect[IO],
    Codec[Int, errands.Encoded],
) =
  errands.enqueue(errand(1)) // does not compile: no TxContext[Tx]
```

A helper for the concrete `Errands[IO, ClientSession]` that calls `enqueue` without a session does not compile either.
`TxContextCompileSpec` in `it` keeps both facts. The fix is to take the session as a parameter, as below, or to call
`enqueueAuto` and mean it. [DESIGN.md](../DESIGN.md#the-transaction-is-a-type-parameter) has the reasoning.

## Carrying the session through a service layer

A service method that takes part in its caller's transaction takes the **posting** side of the store and the session.
`MongoErrands.Posting[F]` is that side of the MongoDB store: `enqueue`, the schedule writes and `unschedule`, without the
worker's and the operator's methods.

```scala
import cats.effect.IO
import com.mongodb.reactivestreams.client.ClientSession

import mongo4s.bson.direct.WireCodec

import errand4s.*
import errand4s.mongo.MongoErrands

import mongo4s.cats.CatsInstances.given
import errand4s.mongo.MongoInstances.given
import errand4s.runtime.cats.CatsInstances.given

final case class Welcome(email: String) derives WireCodec

val welcome = Errand[Welcome]("welcome-email")

def enqueueWelcome(errands: MongoErrands.Posting[IO], mail: Welcome)(using Option[ClientSession]): IO[Enqueued] =
  errands.enqueue(welcome(mail))

client.withTransaction {
  accounts.insertOne(account) *> enqueueWelcome(errands, Welcome(account.email))
}
```

Inside `client.withTransaction` the given `Option[ClientSession]` reaches `enqueueWelcome` through its using
parameter, so the write joins the transaction. Calling `enqueueWelcome` outside a transaction does **not** compile
unless the caller deliberately supplies a `given Option[ClientSession]` (for example `None` through an explicit
`TxContext.none` boundary); it never falls back to auto-commit just because the method does not name the
transaction type. A service that only posts can depend on `ErrandPosting`; a worker process depends on
`ErrandExecution[F]` and `Runner`, without needing the transaction type or the posting methods at all.

## Commit, rollback and cancellation

mongo4s owns the session, commit/rollback and cancellation behaviour; see its transaction guide for the exact
table. From `errand4s`'s side:

* a normal return commits the errand document with the rest of the body;
* a raised error rolls it back;
* a cancelled body is rolled back by mongo4s on cats, zio and kyo; on rapid the server timeout applies;
* a rollback failure is attached as a suppressed exception by mongo4s, not swapped for the original error.

When the body fails, the `enqueue` call may have already built an `Enqueued` value and a run id. That id was
never committed and should not be used for anything outside the body. The successful retry returns the id of
the final committed run. Transactional writes are not visible to other sessions until commit.

## Retries of the body

`withTransaction` retries a `TransientTransactionError` by running the **whole body again**. It retries an unknown
commit result by asking for the commit again, not by redoing the body. An `errand4s.enqueue` inside the body
therefore:

* is idempotent per attempt in the ordinary sense: the rolled-back insert disappears; the next attempt inserts
  a fresh document and the caller gets the final id;
* generates a new `UUIDv7` id per attempt; the abandoned ids are simply never used;
* does not turn a duplicate-key error into a caught-and-forgotten value inside a transaction.

Keys are implemented with an atomic upsert, not insert-then-catch, specifically so an ordinary "already queued"
is a matched update and not an expected duplicate-key error that would abort the transaction. A concurrent
upsert race is a duplicate-key/write conflict; inside `withTransaction` it is left to the driver's transaction
retry. Outside a transaction the store repeats the upsert, up to ten times.

A matched enqueue still writes: it counts itself in the `enqueues` field of the waiting run. The run then belongs to the
transaction, and a worker that tries to claim it waits for the commit. Its handler reads the data the transaction wrote,
not the data from before it.

## Side effects must stay outside

Everything that is not a database write — waking a worker, a metric, a log line, an HTTP call — must happen only
after a successful commit. `errands.enqueue` does none of those things:

* the next poll finds the committed document. Nothing is woken up from inside the body, because the commit may still fail;
* metrics about queue state are read from the database at scrape time, so they see committed documents only;
* enqueue logs are not emitted from inside the body; lifecycle logging is done by the caller/Runner outside;

The same rule applies to your own code inside the body. If a transaction body is retried, its side effects happen
more than once, and if it rolls back, they happened for nothing. Do them after `withTransaction` returns
successfully. A committed job waits for the next poll. If that is too slow, wake the Runners of this process yourself:

```scala
client.withTransaction(results.insertOne(result) *> errands.enqueue(sendLetter(letter))) <* IO(LocalWakeup.signal(errands))
```

`errands` has to be the same store value that the Runner was built with.

## Standalone MongoDB

Transactions need a replica set or a sharded cluster. `MongoErrands.create` sends `hello` and records whether
the deployment has `setName` or is `mongos`. On a standalone server:

* non-transactional `enqueue`, `take`, `extend`, `finish`, `fail`, `returnNow`, `reap`, keys, operations, TTL and
  schedules all work through single-document atomic writes and indexes;
* the job insert is **not** atomic with other application writes; the application must handle a crash between
  its own write and the enqueue (or use a replica set);
* a write with a transaction (`Some` session/TxContext) fails fast in `errand4s` with `TransactionsUnavailable`,
  naming the missing replica set. There is no silent fallback to non-transactional enqueue;
* if another application write reaches the server before `enqueue`, the driver/server reports the same replica-set
  limitation first; that error is still visible, just not translated by this library.

`client.withTransaction` on standalone will fail; do not use it there. A store created against standalone is a
normal store for everything else. The `it` suite runs against both a single-node replica set and a standalone
server.

## Schedules and transactions

`errands.schedule(...)` and `errands.unschedule(...)` also take `TxContext[Tx]`, so they can be part of a
transaction (for example a migration that installs a schedule with its data). `advanceSchedules`, the worker's
schedule tick, is not part of a user transaction: it is a crash-recoverable sequence of single-document writes
and works on standalone too. Occurrence documents are inserted with deterministic ids, so a replay cannot
duplicate them. See [Schedules](schedules.md) for the window protocol.
