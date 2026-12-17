# Errands and retries

[← back to the README](../README.md) · [all guides](README.md)

An errand is a typed, named piece of work. This guide defines one, explains what a handler receives, and
describes the states and the retry rules.

```scala
import scala.concurrent.duration.*

import errand4s.*

val sendLetter = Errand[Letter]("send-letter")
  .retry(Backoff.exponential(1.minute, max = 6.hours), attempts = 8)
```

* [Defining an errand](#defining-an-errand)
* [`Run[A]` and the handler](#runa-and-the-handler)
* [The guarantee](#the-guarantee)
* [States and transitions](#states-and-transitions)
* [Attempts and leases](#attempts-and-leases)
* [Backoff and jitter](#backoff-and-jitter)
* [Permanent failures](#permanent-failures)
* [Defaults and validation](#defaults-and-validation)

## Defining an errand

`Errand[A]` is a case class over a stable `name`, a retry policy and the payload type `A`. `name` is a non-empty
string chosen by the author. It is the compatibility contract between deployed versions; it is never derived from
`getClass.getName`, so renaming a case class or moving a handler does not rename work already in the database.

Calling the errand with a payload produces a typed `Submission[A]`:

```scala
val submission: Submission[Letter] = sendLetter(letter)
```

`.retry(backoff, attempts)` returns a copy with a new policy. `Retry` requires `attempts >= 1`. The policy is
snapshotted into the run document at enqueue time: a new code version with a different `.retry` does not rewrite
already queued runs. `Errand[Letter]("send-letter")` without `.retry` uses `Retry.default`: exponential backoff
from 30 seconds with a factor of 2, no maximum, jitter 0.5 and 5 attempts.

The payload type is checked:

```scala
val wrong: Submission[Letter] = sendLetter(feed) // does not compile
```

## `Run[A]` and the handler

```scala
Runner(errands)
  .handle(sendLetter) { run =>
    mailer.send(run.payload, idempotencyKey = run.id)
  }
  .run
```

`Run[A]` has:

| Field | Meaning |
| --- | --- |
| `id: RunId` | permanent run id, stable across every retry and recovery; also the `_id` of the run document |
| `name: String` | the errand name |
| `payload: A` | the decoded payload |
| `attempt: Int` | 1-based number of this claim, already incremented before the handler starts |
| `maxAttempts: Int` | the snapshot's attempt limit |
| `enqueuedAt: Instant` | when the run document was created |
| `startedAt: Instant` | when this claim began |

`handle` accepts only `Errand[A] => Run[A] => F[Unit]`; passing a `Letter` to an `Errand[Feed]` or a handler that
expects `Run[Feed]` does not compile. A handler returns `F[Unit]`. Normal return is `done`. A raised error follows
the retry policy (see below). `Runner` never gives a handler the lease token or a store handle: a handler cannot
mark itself done, extend its lease or complete before it returns. So a letter cannot be marked as sent before it was.

For a handler that must run under a wrapper, throw `Permanent(cause)` to skip retries. `Run.id` is the value to
use as an idempotency key. Idempotency is the handler's job: a handler that did its work and then lost its lease
may run again with the same id.

## The guarantee

**At least once.** A handler may run more than once, for example if the process died after the work and before the
done write, or if a lease expired and another copy reclaimed the run. Every execution has the same `Run.id`; the
outside world must deduplicate by it. There is no exactly-once mode. The database compare-and-set with the lease
token makes sure two owners cannot both write an outcome, but it cannot undo a side effect already performed.

A normal successful finish is accepted if the claim token is still current, even if its `leaseUntil` has passed
and nobody reclaimed it. If another worker has reclaimed the run, the old worker's `finish`/`fail` returns
`LeaseResult.Late` and changes nothing.

## States and transitions

| State | Meaning | Leaves when |
| --- | --- | --- |
| `pending` | waiting for `runAt`; includes delayed enqueue, retry backoff and a run returned by shutdown | `take` -> `running`; `cancel` -> `cancelled` |
| `running` | leased by a Runner with a current fencing token | `finish` -> `done`; `fail` retry -> `pending`; `fail` permanent/exhausted -> `dead`; `returnNow` -> `pending`; `cancel` -> `cancelled`; another claim after lease expiry keeps it `running` with the next token and attempt; `reap` after expiry with no attempts left -> `dead` |
| `done` | handler returned normally; has `expiresAt` | TTL deletes it |
| `dead` | permanently failed: `Permanent`, attempts exhausted, payload decode failure, or an expired lease with no attempts left | `retryDead` -> `pending`; `cancel` -> `cancelled`; never auto-deleted |
| `cancelled` | operator cancelled it; has `expiresAt` | TTL deletes it |

"Ready" and "scheduled" are not stored states: a pending run is ready exactly when `runAt <= now`. `take` is therefore driven by the index on pending runs and the server clock, not by a maintenance job flipping states.
The `attempts` counter is incremented in the same atomic update that makes a run `running`; it is not incremented
when the handler fails.

## Attempts and leases

`take(upTo, of, worker, lease, includeExpired)` claims due pending runs (and, when `includeExpired` is true,
running runs whose lease has expired and have attempts left). Each claim:

* increments `attempts` (the first claim is attempt 1);
* increments `leaseToken` (the fencing token, starting from 0 and never reused);
* sets `owner` and `leaseUntil = serverNow + lease`.

While the handler runs, the Runner calls `extend` every third of the lease. `extend` only changes the expiry while
the token stays the same. A failed renewal is retried until the lease would be over; a `Late` answer means the lease was lost and the
handler is cancelled (where the runtime can cancel it). A claim whose process died is reclaimed when its lease
expires; that is a new attempt and requires attempts left. `reap(of)` moves an expired running run with
`attempts >= maxAttempts` to `dead` with reason `Abandoned`. Only the names passed to `reap` are touched.

`returnNow(claim)` is the graceful stop: it puts the run back to pending and **subtracts one from `attempts`**
(never below zero), so a deployment is not charged as a task failure. A run with `attempts = 1` returned this way
is claimable again. `fail` never returns an attempt: a failed handler consumes it.

## Backoff and jitter

`Backoff.exponential(initial, max = ..., factor = 2.0, jitter = 0.5)` and `Backoff.fixed(delay)` are the two
constructors. `Backoff.exponential(initial)` leaves no maximum. The delay after the `k`-th failed attempt is

```
base = min(max, initial * factor^(k-1))     // exponential
base = initial                               // fixed
delay = base * (1 - jitter * random)        // random in [0, 1]
```

The default `jitter = 0.5` is equal jitter: uniform in `[base/2, base]`. The maximum is applied before the jitter
factor and jitter never exceeds 1, so a configured `max` is a real ceiling. A negative delay, a jitter outside 0..1 or a factor below 1 is refused with `InvalidBackoff`. Overflow saturates at the maximum (or at `Long.MaxValue` ms when
there is no maximum). Jitter uses `Effect.randomDouble`; tests can supply a deterministic runtime.

## Permanent failures

* Throw `Permanent(cause)` (it is a `RuntimeException`) from the handler to move the run straight to `dead`.
  `Failure.kind` is `Permanent`; the cause's message is stored in `lastError` in the database.
* Any other error is a `Handler` failure. If `attempt < maxAttempts`, the run becomes pending at
  `serverNow + backoff(attempt)`; on the last attempt it becomes `dead`.
* A payload that `Codec.decode` rejects never reaches the handler. The Runner writes `dead` with
  `FailureKind.Decode` and a clear reason, not eight retries. This is why breaking payload changes should use a new
  errand name (for example `send-letter.v2`); see [MongoDB](mongodb.md#versions).

`lastError` is kept for operators in the database. It is not put into the default logs or into any metric. A
handler message is truncated to 1000 characters before it is stored. `deadLetters` returns `Failure` details;
`inspect` returns the run including its payload and last error. See [Operations](operations.md).

## Ordering

There is no ordering guarantee. A ready run is considered oldest-due first when a slot is free, but two
concurrent handlers, different retry backoffs and a second copy reorder completions. Ordering inside a key is not
promised. There is no priority field.

## Defaults and validation

| Thing | Default |
| --- | --- |
| `Retry.attempts` | 5 |
| `Retry.backoff` | `Backoff.exponential(30.seconds)` (factor 2, jitter 0.5, no max) |
| `runner.lease` | 30 seconds |
| lease renewal | every third of the lease |
| `runner.pollEvery` | 1 second, with random jitter in [0.8, 1.0] of the interval |
| `runner.reclaimEvery` | 30 seconds |
| `runner.missedGrace` | 1 minute |
| `runner.shutdownGrace` | 30 seconds |
| `retention` (done/cancelled) | 7 days, or the errand's `withRetention` |
| `deadRetention` | none — dead runs stay until deleted manually or cancelled |
| `dropPayloadOnFinish` | false |
| `keyScope` | `KeyScope.Pending` |

An empty errand name, a name with leading or trailing whitespace, a negative `retention`/`deadRetention`,
`attempts < 1`, a negative `after`, a non-positive lease or a handler `timeout`/`lease` below one millisecond is an error; [Errors](errors.md#validation) lists which.
A zero retention is accepted (the TTL monitor may delete the document at its next pass). Duplicate handler
names and non-positive concurrency are rejected when building a Runner. See [Runner](runner.md),
[Schedules](schedules.md) and [Keys](keys.md).
