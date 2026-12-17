# Errors

[← back to the README](../README.md) · [all guides](README.md)

The library uses ordinary exceptions for failures and small enums for expected outcomes. The distinction matters:
`Late` is not an exception, and a handler failure is a normal recorded outcome.

* [`LeaseResult.Late`](#leaseresultlate)
* [`Change`](#change)
* [`Permanent`](#permanent)
* [`CodecException` and decode failures](#codecexception-and-decode-failures)
* [Mongo store errors](#mongo-store-errors)
* [Validation](#validation)
* [mongo4s errors](#mongo4s-errors)
* [What is safe to log](#what-is-safe-to-log)

## `LeaseResult.Late`

`extend`, `finish`, `fail` and `returnNow` return `LeaseResult`:

```scala
enum LeaseResult:
  case Extended(until: Instant)
  case Accepted
  case Late
```

`Late` means the document was not `running` with the caller's current `leaseToken` any more: another claim has
incremented the token, or the run was cancelled/finished. It is not an error: the handler did its work after the
world moved on. The Runner logs/counts it as a lost lease and writes nothing else. Expiry alone does **not**
produce `Late`; only a changed token/state does. That is why a lone worker whose lease ran out but nobody reclaimed
may still finish successfully.

`Extended(until)` gives the new expiry; `Accepted` is a successful finish/fail/return write. `take` never returns
`Late`; it simply returns as many runs as it could claim (possibly zero).

## `Change`

`retryDead`, `cancel` and `unschedule` return `Change`:

```scala
enum Change:
  case Requeued
  case Cancelled
  case Unscheduled
  case NotFound
  case WrongState
  case KeyConflict
```

The success values are `Requeued` (retryDead), `Cancelled` (cancel) and `Unscheduled` (unschedule). `NotFound`
means the id does not exist. `WrongState` means it exists but the operation does not apply (retry a non-dead run,
cancel a done/cancelled run). `KeyConflict` is returned by `retryDead` when another active run holds the same
name and key; the dead run is unchanged. `Change.changed` is true for the three success values.

## `Permanent`

`Permanent(cause: Throwable)` is a `RuntimeException`. Throw it from a handler to skip retries:

```scala
throw Permanent("the address is syntactically invalid")
// or
throw Permanent(RuntimeException("no such mailbox"))
```

It is stored as `FailureKind.Permanent`; the run goes to `dead` immediately, with the cause's message in
`lastError` (truncated to 1000 characters if longer). Any other raised error is `FailureKind.Handler` and follows
the retry policy. `Permanent` is a wrapper, not a special error code; its cause may be any Throwable.

## `CodecException` and decode failures

`Codec.encode`/`Codec.decode` return `Either[CodecException, _]`. `CodecException` extends `RuntimeException`
and carries a message and optional cause.

* encoding fails during `enqueue`/`schedule`: the call fails with the `CodecException`; nothing is written.
* decoding fails while the Runner prepares a handler: the Runner calls `fail(claim, Failure(Decode, message),
  None)`. The run becomes `dead`; the handler is never called. It is not retried.
* an in-memory test with a real `Encoded` type (see [Testing](testing.md#a-real-codec-encoded-is-a-type-parameter))
  exercises the same path without a server.

## Mongo store errors

| Error | When |
| --- | --- |
| `errand4s.mongo.UnsupportedMongoVersion` | `MongoErrands.create` when `hello.maxWireVersion < 17` (MongoDB older than 6.0) |
| `errand4s.mongo.TransactionsUnavailable` | a transactional `enqueue`/`schedule`/`unschedule` on a deployment whose `hello` has no `setName` and is not `mongos`; the message names the replica-set requirement |
| `errand4s.mongo.IndexConflict` | startup finds an existing index of the same name with a different definition |
| `mongo4s.MongoError` subtypes (e.g. `DuplicateKey`, `Failed`, `Unavailable`, `Timeout`) | driver/server failures propagated through mongo4s; the store only catches duplicate keys where documented (enqueue retry, `retryDead` → `KeyConflict`) |
| `errand4s.UnreadableSchedules` | a due schedule has a rule this version cannot read; the Runner reports it as `PollFailed` and goes on with the others |
| `errand4s.HandlerTimedOut` | `Runner.withHandlerTimeout` exceeded; recorded as a retryable `Handler` failure |

## Validation

| Error | When |
| --- | --- |
| `errand4s.InvalidConfiguration` | thrown by `Runner.handle` for an empty errand name, `concurrent` below 1, or a `timeout`/`lease` that is set and below one millisecond; by `retry` for `attempts` below 1; by the `with…` methods of `EnqueueOptions`, `HandlerOptions` and `MongoErrandsConfig` for a value out of range; raised by `runDue(maxClaims)` for a bound below 1 |
| `errand4s.DuplicateHandler` | thrown by `Runner.handle` when the name already has a handler; it is an `InvalidConfiguration` |
| `errand4s.InvalidBackoff` | thrown for a negative delay, a factor below 1 or a jitter outside 0..1 |
| `IllegalArgumentException` | thrown by the Runner's settings for a duration out of range, and by `Cron` for an expression it does not support |
| `IllegalArgumentException`, raised in the effect | `enqueue` or `schedule` with an empty errand name, a negative `after` or a rule with no occurrence; `take` with a lease that is not positive |

The identifiers `RunId`, `ScheduleId` and `WorkerId` are opaque types; use `RunId("...")` / `.value` to cross a
string boundary. `Inspected.state` is `RunState` (`Pending`, `Running`, `Done`, `Dead`, `Cancelled`), with
`.label` for the lowercase storage spelling. `Inspected` also exposes `key`, `owner`, `leaseUntil` and `startedAt`.

`MongoError` is mongo4s's typed translation of the driver's errors; match on it rather than on raw codes. In a
transaction, an expected "already queued" does not raise a duplicate-key error; it is a matched upsert. A
concurrent upsert race can surface as a write conflict/duplicate key; inside `client.withTransaction` it is
subject to the driver's transaction retry. See [Transactions](transactions.md#retries-of-the-body).

## mongo4s errors

`MongoErrands` does not re-wrap mongo4s errors for driver operations. `database` is the mongo4s database, so
`database.underlying` and the driver's exceptions are reachable as documented by mongo4s. The `Codec[A, BsonValue]`
bridge turns BSON encode/decode failures (`BsonError`) into `CodecException`. `mongo4s.MongoError.translate` is
private to mongo4s; the store detects duplicate keys by the server's `E11000` code/message without relying on
internal APIs.

## What is safe to log

Safe: errand name, run id, attempt/max attempts, state, durations, `LeaseResult`/`Change` values, error **class**
names, the database's error code/category. Not safe by default: the payload, the dedupe key, an `Inspected`
value, the full `lastError.message` (a handler's message can include addresses or tokens). `lastError` is kept in
the database for operators to fetch explicitly; the default `ErrandLogging` helper never logs it. This is the
same privacy rule as the metrics: no task content in logs or metrics. See [Observability](observability.md).
