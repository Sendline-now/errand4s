# Operations

[← back to the README](../README.md) · [all guides](README.md)

The library has no web UI. Operators use the same `Errands` value from a service endpoint, an admin task or a
test.

```scala
for
  dead <- errands.deadLetters(by = Some("send-letter"), limit = 20, after = None)
  _ = dead.foreach(entry => println(s"${entry.id} attempt=${entry.attempts} ${entry.lastError}"))
  result <- errands.retryDead(dead.head.id)
  _ <- errands.cancel(dead.last.id)
  inspected <- errands.inspect(dead.head.id)
  stats <- errands.stats
yield (result, inspected, stats)
```

* [`deadLetters`](#deadletters)
* [`inspect`](#inspect)
* [`retryDead`](#retrydead)
* [`cancel`](#cancel)
* [`stats`](#stats)
* [What has no operation](#what-has-no-operation)

## `deadLetters`

```scala
def deadLetters(by: Option[String], limit: Int, after: Option[DeadCursor])(using Effect[F]): F[List[DeadLetter]]
```

Returns `DeadLetter(id, name, attempts, lastError, finishedAt)` in newest-first order by `(finishedAt desc, id asc)`.
`by` filters by errand name; `limit <= 0` returns an empty list. The cursor is `DeadCursor(finishedAt, id)` and
selects entries strictly after that position in the same order. `lastError` is `Option[Failure]` where
`Failure(kind, message)` and `kind` is `Handler`, `Permanent`, `Decode`, `Abandoned` or `Cancelled`. The summary
does not include the payload or the key. They stay in the run document and are read explicitly with `inspect`.
Dead runs have no TTL; they stay until `retryDead` or `cancel` moves them out or they are deleted by hand.

## `inspect`

```scala
def inspect(id: RunId)(using Effect[F]): F[Option[Inspected[Encoded]]]
```

Gives the run document as `Inspected(id, name, payload, state, attempts, maxAttempts, retry, enqueuedAt, runAt,
lastError, finishedAt)`. `payload` is still encoded (`Encoded` is `BsonValue` for Mongo); decode it with the same
`Codec` the handler uses if you need the domain value. `None` means there is no such run. Inspect returns the
payload and is an operator action: do not log the whole `Inspected` value, and do not expose it without access
control.

## `retryDead`

```scala
def retryDead(id: RunId)(using Effect[F]): F[Change]
```

Moves a `dead` run back to `pending` with the same `id`, `payload`, `key` and `retry` snapshot, `attempts = 0`,
`runAt = now`, and clears `finishedAt`/`expiresAt`/lease fields. The handler's idempotency key stays the same. The
answer is one of:

| `Change` | Meaning |
| --- | --- |
| `Requeued` | the dead run is pending again |
| `NotFound` | no run with that id |
| `WrongState` | the run exists but is not `dead` (it may be pending, running, done or cancelled) |
| `KeyConflict` | another pending run (or running run in strict scope) already holds the same name and key |

`KeyConflict` leaves the dead run unchanged. Resolve the conflicting run first. `done` and `running` cannot be
retried; a running run must finish, be cancelled or lose its lease first.

## `cancel`

```scala
def cancel(id: RunId)(using Effect[F]): F[Change]
```

* `pending`: immediately `cancelled`, with `finishedAt` and `expiresAt`.
* `running`: changes state to `cancelled` and clears lease fields. The state change invalidates the owner's
  token; its next renewal/finish receives `Late`, and its Runner cancels the handler where the runtime can. A
  handler may already have had side effects; at-least-once applies.
* `dead`: moves to `cancelled`, clearing it from the dead-letter listing. The TTL eventually removes it.
* `done` or already `cancelled`: `WrongState`.
* unknown id: `NotFound`.

A cancelled run is never retried. Cancelling one occurrence of a schedule does not cancel the schedule or its
other occurrences. Cancelled runs get `expiresAt = now + retention` (the errand's `withRetention` when it has one);
`done` runs get their expiry at finish.

## `stats`

```scala
def stats(using Effect[F]): F[QueueStats]
```

`QueueStats(ready: Long, running: Long, dead: Long, oldestReadyAge: Option[FiniteDuration])`. `ready` counts
pending runs with `runAt <= now` and attempts left (a due run of the same errand name can be counted even if this
process does not handle it). `oldestReadyAge` is `now - min(runAt)` over those runs, or `None` when there are none;
ages are clamped at zero. The metrics integration reads these values at scrape time; see
[Observability](observability.md). The method is a read, not a snapshot across collections; concurrent state
changes can make the four numbers momentarily inconsistent.

## Finding runs by key and listing queues

```scala
for
  found       <- errands.findByKey("send-letter", s"letter:${letter.id}") // latest run with that name + key
  waiting     <- errands.pending(Set("send-letter"), 50)                 // pending, oldest runAt first; empty set = all kinds
  inFlight    <- errands.running(Set("send-letter"), 50)                 // running, earliest lease expiry first
  definitions <- errands.schedules(Set.empty, 100)                       // ScheduleInfo(id, errandName, rule, missed, nextAt)
  perKind     <- errands.statsByKind                                     // Map[errand name, QueueStats]
  requeued    <- errands.retryAllDead("send-letter", limit = 100)        // returns how many became pending
  removed     <- errands.unscheduleExceptAuto(Set(sendLetterScheduleId)) // removes definitions not in the set
yield (found, waiting, inFlight, definitions, perKind, requeued)
```

`findByKey` returns the newest run with that name and key regardless of its state, from an index. `pending` and `running`
include `Inspected` (payload and key included; treat them as operator data). `retryAllDead` walks the newest
dead entries of one kind and calls `retryDead` on each; entries whose key conflicts with a live run stay dead
and are not counted. `schedules` returns the stored definitions without the pending window; `inspect` and
`deadLetters` remain the detailed views. `unscheduleExcept` and `unscheduleExceptAuto(keep)` remove every stored
schedule whose id is not in the application's full set and return how many were removed; use it at startup to
clean up schedules deleted from code. `statsByKind` aggregates only pending, running and dead documents using the
partial indexes; finished history is not scanned. `findByKey` is also available on `ErrandPosting`, where an
enqueue-side component only needs that side.

## What has no operation

No pause/resume of queues, no priority changes, no bulk retry other than `retryAllDead` and no delete of a handler's
side effects, no web UI. Individual dead runs can be retried or cancelled one id at a time. A program can of course read
`MongoErrands.database` or the underlying driver via mongo4s's `underlying` if it needs a data migration.
