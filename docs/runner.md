# Runner

[← back to the README](../README.md) · [all guides](README.md)

`Runner` claims ready errands, runs their handlers with a renewed lease, records the outcome and advances
schedules. It is effect-polymorphic and lives in `errand4s-core`.

```scala
val runner =
  Runner(errands)
    .handle(sendLetter)(run => mailer.send(run.payload, idempotencyKey = run.id))
    .handle(refreshFeed, concurrent = 2)(run => refresh(run.payload))
    .pollEvery(1.second)
    .reclaimEvery(30.seconds)
    .missedGrace(1.minute)
    .shutdownGrace(30.seconds)
    .writeRetryEvery(100.millis)
    .withHandlerTimeout(1.minute)
    .lease(30.seconds)
    .observe(metrics.observer)

runner.run // F[Unit], runs until cancelled
```

`run` needs `using errand4s.Effect[F]` and `handle` needs the payload's `Codec[A, Encoded]` and the same Effect.
The method returns only the effect; there is no blocking thread or `Future` in the signature.

* [Registering handlers](#registering-handlers)
* [What the loop does](#what-the-loop-does)
* [Lease renewal and lost leases](#lease-renewal-and-lost-leases)
* [Concurrency and ordering](#concurrency-and-ordering)
* [Graceful shutdown](#graceful-shutdown)
* [Unknown kinds and rolling deployments](#unknown-kinds-and-rolling-deployments)
* [Settings](#settings)

## Registering handlers

```scala
def handle[A](
    errand: Errand[A],
    concurrent: Int = 1,
    timeout: FiniteDuration | Option[FiniteDuration] = Duration.Zero,
    lease: FiniteDuration | Option[FiniteDuration] = Duration.Zero,
    onDead: Option[(Run[A], Failure) => F[Unit]] = None,
)(body: Run[A] => F[Unit]): Runner[F, E]
```

returns a new Runner with one more
handler. Handlers are registered by the errand **name**, not by object identity. A second handler for the same
name, including one with a different payload type, throws `DuplicateHandler` (an `InvalidConfiguration`) on
the `handle` call, before any work is claimed. An empty errand name and `concurrent < 1` are rejected the same
way.

A `timeout` or `lease` given as a duration or as `Some(duration)` overrides the Runner-wide value for this errand
only. `Duration.Zero` and `None` inherit it. A value that is set must be at least one millisecond: `Some(Duration.Zero)`,
a negative value or `500.micros` throws `InvalidConfiguration`. The same settings can be bundled in
`HandlerOptions` and passed to `handleWith`, for example
`handleWith(sendLetter, HandlerOptions.default.withConcurrency(2).withTimeout(1.minute).withLease(90.seconds))(body)`.
`handleWith(errand, options, onDead)(body)` sets the callback too. `HandlerOptions` has a private constructor:
start from `HandlerOptions.default`.
Retention is set on the errand definition itself: `sendLetter.withRetention(1.hour)` overrides the store's
`retention` for runs of that errand, including their `done` expiry, cancellation and the runs of its schedules.
`onDead` is called once after the dead write is accepted, with the decoded `Run[A]` and the `Failure`. It is
at-most-once: a process that stops between writing the state and calling the callback loses the call. A callback
that fails is reported as `RunnerEvent.OnDeadFailed(name, runId, errorClass)` and not retried; the callback must not
be the only place where a domain invariant is recorded. It is not called for a decode failure, because no payload
can be decoded, and not for a run that the reaper buries as `Abandoned` after its worker died: the reaper writes
those in bulk and reports only `RunnerEvent.Abandoned(count)`.

`Runner(errands)` itself needs no `Effect`; `run` does. The Runner is immutable: every builder method returns a
new Runner with one setting changed. The schedule tick runs for the names in the handler registry; only register
an errand with the payload type its handler expects. See [Errands and retries](errands.md) and
[Schedules](schedules.md).

## What the loop does

1. Start the polling loop. There is no leader and no separate scheduler process; every copy can claim and can
   advance a schedule.
2. A failed poll (store unavailable, primary step-up, a transient driver error) is caught: the Runner reports
   `RunnerEvent.PollFailed`, waits and polls again. It does not stop; only cancellation stops the loop.
3. Advance the due schedules, at most once per `pollEvery`. With more than one registered kind, ask `actionable(handledNames, includeExpired)` which kinds have something to take: one question for all of them, not one per kind. With one kind, skip the question and try to take. If a kind has free slots, call
   `take(upTo = free, of = Set(name), worker, lease, includeExpired)` for that kind. One kind at a time gives the
   oldest-due order per kind and prevents a busy kind from starving a rare one.
4. Decode each claimed payload with the codec registered for its name, including a decoder that throws. A decode
   error is recorded as
   `fail(claim, Failure(Decode, reason), retryIn = None)`; the handler is not called and the run becomes dead.
5. Start the handler as a separate fiber. Reserve the slot before start so the per-kind free-slot count includes
   handlers that are still finishing.
6. Race the handler against a lease keeper. The keeper sleeps a third of the lease and calls `extend`. A failed `extend` is repeated every `writeRetryEvery`. When the last confirmed lease runs out, because `extend` kept failing or never answered, the handler is cancelled and nothing is written for the old claim. A lease is counted from before the request that renewed it.
7. On normal return call `finish(claim)`. On an error call `fail(claim, failure, retryIn)` with `retryIn = None`
   for `Permanent` or when `attempt >= maxAttempts`, otherwise the backoff delay for this attempt. A handler that cancels itself counts as failed. An outcome of
   `LeaseResult.Late` is a lost lease and changes nothing.
   A failed outcome write is retried every `writeRetryEvery` while a lease keeper keeps renewing the claim, so a
   finished handler is not run again just because the first `finish` write failed. Only a lost token (`Late`)
   stops the retry loop.
8. When a poll took work or a handler finished, poll again at once; when every slot is busy, wait without a database
   query until a handler finishes, checked every millisecond. Otherwise sleep `pollEvery` with a random factor in
   [0.8, 1.0], then poll again; a handler that finishes in the meantime ends the sleep within a millisecond, and so
   does an enqueue in the same process within 50 ms when no handler is running. The length is a liveness choice, not a
   correctness one: a poll may run late; the server clock and the indexes decide eligibility.

`withHandlerTimeout(d)` races the handler against a sleep of `d`. If the sleep wins, the handler is cancelled and
`HandlerTimedOut(d)` follows the normal retry policy (a `Handler` failure, counted attempt). The timeout is
per handler invocation, not a lease setting; without it a stuck handler holds its slot and renews its lease forever.
`withoutHandlerTimeout` removes it. A timeout **cancels and waits for the handler**: `race` does not return until
the loser has observed cancellation. A blocking client such as `IO.blocking(Thread.sleep(...))` cannot be
interrupted, so the deadline is reported after the blocking call returns, not after `d`; the slot and the lease
are held for that whole time. A handler in an uncancelable step behaves the same way. The work may already have
happened before the timeout is reported, and the retry may do it again (at-least-once). Put the first deadline in
the client itself (SMTP, HTTP, the blocking executor), and use the Runner timeout as the outer safety net.
`runner.deadOnTimeout` changes what a timeout means: instead of following the retry policy it writes the run
dead immediately; `retryOnTimeout` restores the default.

`enqueueAuto` also wakes the Runners that were built with the same store value in the same process, so a local job does
not wait for `pollEvery`. Everything else waits for the next poll: a job from another process, from another store value,
or from a transaction, which nobody may see before the commit.
[Transactions](transactions.md#side-effects-must-stay-outside) shows how to wake the Runner after a commit.

## Processing what is due once

`runner.runDue: F[Int]` advances the registered schedules, takes only work that is due, waits for those handlers
and returns how many runs it claimed (a retried attempt is another claim). It polls again while the last poll
claimed something, so a retry with a zero backoff is handled in the same call. It does not start the polling
loop, sleep for `pollEvery`, reclaim future work, or stop timers; with `ManualClock` a test can enqueue, advance
the clock, call `runDue` and inspect the result without background fibers. It is also useful for a command-line
job that should drain the currently ready queue and exit. A delayed run stays pending, and a failed run with a
non-zero backoff stays pending until the clock reaches its retry time.

`runDue` stops claiming after 10,000 runs (`Runner.RunDueLimit`); `runDue(maxClaims)` sets another bound, at least
one. The bound matters when a handler enqueues its own errand: without it the call would never return. Call it
again while it returns the bound to drain a longer queue. When `runDue` is cancelled or a poll fails, it stops the
same way `run` does: running handlers get `shutdownGrace` to finish, and the rest are cancelled and returned to the
queue.

## Events and logs

`RunnerEvent.Retried` and `RunnerEvent.Dead` carry `errorClass: String`, the throwable class name (never its
message), and `ErrandLogRecord` carries the same field. `ErrandLogging` writes `claimed` at debug; the done,
retry and dead lines remain at info/warn. `ErrandLogging` does not log payloads.

Expired leases are reclaimed on the slower `reclaimEvery` cadence (default 30 seconds): on those polls
`includeExpired` is true and `reap(handledNames)` is called once before `actionable`. Between them only pending-due work is queried. A poll that took over expired runs looks for more at once, so the runs of
a crashed copy do not wait for `reclaimEvery` one by one. A poll compares with the server's clock inside its queries
(`$$NOW`), so it does not ask the server for the time first. A poll that finds nothing sends at most two small
commands, however many kinds are registered: the due schedules, once per `pollEvery`, and one `distinct`; with one
kind there is no `distinct`, and the poll is the one `take` that finds nothing. The server's time is read only to
advance a schedule that is due.

`reap` moves only expired running runs whose attempts are exhausted to `dead` with `FailureKind.Abandoned`. `RunnerEvent.Abandoned(count)` tells how many there were. An
expired running run with attempts left is simply claimable by the next `take(..., includeExpired = true)`, with
`attempts + 1` and the next lease token. The run's `runAt` is not changed by a reclaim.

## Lease renewal and lost leases

The lease lives in the job document. Its fields are `owner`, `leaseUntil` and `leaseToken`. `extend` succeeds
while the document is still `running` with the same token, even if the old expiry has already passed and nobody
reclaimed it. A new claim increments the token; from that moment the old worker's `extend`, `finish`, `fail` and
`returnNow` all return `Late`. `cancel` changes the state out of `running` and also invalidates the old token.

`race(attempt(handler), keeper)` cancels the loser. If the keeper returns `Late`, the handler is cancelled where
the runtime supports prompt cancellation; the database protection does not depend on that. A handler busy on a CPU
may keep running for a while (rapid interrupts a thread that has to notice), but its old token cannot overwrite the
new owner's outcome.

A handler that finished its work just before the lease expired but before any reclaim still returns normally and
its `finish` is accepted. This is why expiry is not in the finish filter. If another worker reclaimed the run
first, the old finish gets `Late` and the new owner's outcome stands. At-least-once still applies: a handler that
did all its work and was killed before `finish` runs again with the same `run.id`.

## Concurrency and ordering

`handle(errand, concurrent = n)` bounds how many handlers of that name run **in this Runner**. Default is 1.
Kinds do not share slots: a slow feed cannot occupy a letter's slot. With five copies each configured
`concurrent = 4`, up to twenty handlers of that kind can run across the cluster. There is no cluster-wide
semaphore; a cluster-wide limit would need a separate heartbeated reservation document and
is deliberately postponed. The documentation and metrics call the limit "per worker", not "global".

There is no ordering guarantee, including inside a key. A ready run is picked oldest-due first when a slot is
free, but concurrent handlers, retries with different backoffs and other copies reorder completions.

## Graceful shutdown

`Runner.run` is cancelled to stop. On cancellation it:

1. sets the stopping flag so no new `take` happens;
2. lets handlers already running finish for `shutdownGrace` (default 30 seconds), checking their completion flags;
3. at the deadline cancels the handlers that are left and returns all their runs to the queue at once, with their
   attempts (`attempts - 1`, floor zero). It does not wait for a handler that ignores cancellation, and waits at most
   five seconds for the database;
4. returns in the same way the runs that were being claimed when the stop came.

A handler that ignores cancellation may still be alive when another copy picks up the returned run; its eventual
`finish` is `Late` because `returnNow` moved the state and the next claim has a new token. This is the same
at-least-once trade-off as a crash. A graceful shutdown waits for as many in-flight handlers as fit in the grace
period and does not wait forever for the rest.

## Unknown kinds and rolling deployments

`take` and `reap` are always given the names registered in this Runner, and `actionable` is asked only about
those names. A document for `"send-letter.v2"` is invisible to a copy that only knows `"send-letter"`: not
claimed, not failed, not reaped. Its lease may expire while no known copy exists; a copy that later knows the name
can reclaim it (a new attempt) or reap it. This is how a new errand is introduced during a rolling deployment
without coordinating restarts. Register handlers for all names the old version still has to finish.

A breaking payload change uses a new name such as `send-letter.v2`. A copy that knows the name but cannot decode
the payload does not retry it: it dead-letters it with `FailureKind.Decode`. Retry policy is snapshotted in the run
document at enqueue; `concurrent` limits are local to each Runner and may differ during a rollout. See
[MongoDB](mongodb.md#versions) for the full rules.

## Settings

| Method | Default | Effect |
| --- | --- | --- |
| `pollEvery(d)` | 1 second | idle poll interval; actual sleep is `d * random[0.8, 1.0]` |
| `reclaimEvery(d)` | 30 seconds | how often expired leases are reclaimed and `reap` runs |
| `missedGrace(d)` | 1 minute | current vs missed boundary passed to `advanceSchedules` |
| `shutdownGrace(d)` | 30 seconds | how long running handlers may finish on cancellation |
| `lease(d)` | 30 seconds | lease length requested on `take`; renewed every `d / 3` |
| `writeRetryEvery(d)` | 100 ms | delay between retries of a failed `finish`/`fail` write |
| `withHandlerTimeout(d)` / `withoutHandlerTimeout` | no timeout | per-invocation handler deadline; expiry is a retryable `Handler` failure |
| `observe(observer)` / `onEvent(f)` | empty | receives `Claimed`, `Done`, `Retried`, `Dead`, `LeaseLost`, `Returned`, `Abandoned`, `OnDeadFailed` and `PollFailed`; observer errors are ignored |

`pollEvery`, `reclaimEvery` and `lease` must be positive; the two grace values may be zero. Changing a setting
returns a new immutable Runner. The worker id is generated once per `run` from the host name, the process id and a random part; the
owner string is for debugging only, the fencing token is the protection.
