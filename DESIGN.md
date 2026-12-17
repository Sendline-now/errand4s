# Design notes

[← back to the README](README.md)

Why `errand4s` is shaped the way it is. What it does is in the [guides](docs/README.md).

* [One document is both the job and the outbox](#one-document-is-both-the-job-and-the-outbox)
* [At least once, and no more than that](#at-least-once-and-no-more-than-that)
* [The transaction is a type parameter](#the-transaction-is-a-type-parameter)
* [A token decides, not the clock](#a-token-decides-not-the-clock)
* [Attempts are counted when a run is claimed](#attempts-are-counted-when-a-run-is-claimed)
* [The Runner owns the outcome](#the-runner-owns-the-outcome)
* [Stopping gives work back](#stopping-gives-work-back)
* [A key guards the queue, not the handler](#a-key-guards-the-queue-not-the-handler)
* [The server's clock is the only clock](#the-servers-clock-is-the-only-clock)
* [Indexes hold live work only](#indexes-hold-live-work-only)
* [Schedules have no leader](#schedules-have-no-leader)
* [Cron is wall-clock time, Every is elapsed time](#cron-is-wall-clock-time-every-is-elapsed-time)
* [A name is a contract between versions](#a-name-is-a-contract-between-versions)
* [A second effect interface](#a-second-effect-interface)
* [The store is an interface](#the-store-is-an-interface)
* [Deliberately not done](#deliberately-not-done)

## One document is both the job and the outbox

An outbox usually has two parts: a table of messages written with the data, and a relay that moves them to a queue.
Here the message is the job. `enqueue` inserts one document, in the caller's transaction if there is one, and a Runner
claims that same document. There is no relay to operate and no second write to lose.

The cost is that the queue lives in the same database as the data. That is the point: only then can one commit cover
both.

## At least once, and no more than that

A process can die after a handler has sent the letter and before the database has heard about it. Nothing on the
database's side can tell that apart from a letter never sent, so the run is done again. Every execution has the same
`Run.id`, and the mailer, the payment provider or your own table is the place to recognise it.

A library that says "exactly once" moves this problem to the small print.

## The transaction is a type parameter

`Errands[F, Tx]` names the transaction it understands, and `enqueue` asks for a `TxContext[Tx]`. The obvious
alternative is a parameter with a default, `using session: Option[Session] = None`. It has a trap: a helper that is
generic over the store loses the concrete session type, the compiler falls back to the default without a word, and the
job is written outside the transaction. For an outbox that is the worst bug there is, because nothing fails.

So there is no default. Inside `client.withTransaction` the context is found. Outside it, `enqueue` does not compile,
and `enqueueAuto` says in its name that it commits on its own. The tests keep both facts with `typeCheckErrors`.

On a standalone server, which has no transactions, a write with a session is refused with `TransactionsUnavailable`
rather than sent without one.

## A token decides, not the clock

A claim carries a lease and a token, and each new claim of a run increments the token. `extend`, `finish`, `fail` and
`returnNow` match the state and the token, and leave the expiry out.

If the lease ran out a second ago and nobody has taken the run, its worker is still the only one that did the work, and
refusing its `finish` would only send the letter twice. If somebody has taken it, the token has changed, the late write
matches nothing, and the answer is `Late`. A worker can never overwrite its successor, whatever the clocks say.

The worker's own clock still has one job. A lease is counted from before the request that renewed it, and once that
time has passed without an answer the handler is cancelled, so that a worker cut off from the database stops instead of
working beside its successor.

## Attempts are counted when a run is claimed

Counting failures misses the worst kind of job, the one that takes the process down: it never gets to report a failure,
and it comes back forever. The counter goes up in the same update that makes a run `running`. When a lease expires on
the last attempt, the run is buried as `Abandoned`.

## The Runner owns the outcome

A handler gets a `Run[A]` and returns `F[Unit]`. It has no access to the lease or to the store, so it cannot mark a run
as done before the work is done. Returning is done, an error follows the retry policy, and `Permanent` ends the run.

A handler that has finished is not run again because the write that follows it failed: the Runner repeats the write, and
keeps the lease while it does. A handler that cancels itself counts as failed, or its slot would be lost.

## Stopping gives work back

A deployment is not a failure. When the grace period is over, the Runner cancels what is still running and returns each
run to the queue with its attempt. The same holds for runs that were being claimed when the stop came: the claim is
waited for, because a run claimed and then forgotten would wait for its lease to expire.

The wait is bounded everywhere. A handler that ignores cancellation, or a database that does not answer, cannot hold
the process.

## A key guards the queue, not the handler

With the default `KeyScope.Pending` a second `enqueue` with the same key does nothing while a run is waiting, and
queues a new one while a run is executing. Refusing in the second case would lose an edit: the running handler has
already read the old data.

One case is subtle. A transaction changes the data and enqueues a key that is already waiting. If that enqueue wrote
nothing, a worker could claim the waiting run before the commit, read the old data, and finish, and the change would
never be handled. So the enqueue does write: it counts itself on the waiting run. The document then belongs to the
transaction, and a claim has to wait for the commit.

It is one upsert, not an insert and a caught error, because a duplicate key error aborts a MongoDB transaction.

## The server's clock is the only clock

Whether a run is due and whether a lease has expired is decided with `$$NOW` inside the update, or with the server's
time read just before. Workers with different clocks agree.

An update pipeline has its price: in it, a string that begins with `$` is an expression. Every value that comes from
the user is wrapped in `$literal`, and the tests store payloads, keys and errors such as `$state` and `$$secret`.

## Indexes hold live work only

The queue's indexes are partial: pending runs, running runs, dead runs. A million finished documents are not in them,
and the [measured plans](docs/mongodb.md#measured-query-plans) examine one key for a claim. Finished runs are removed by
a TTL index, and nothing depends on when that happens. Dead runs stay until somebody decides.

## Schedules have no leader

An occurrence has the id `sched:<schedule>:<instant>`. Every copy may advance a schedule, all of them compute the same
ids, and the database keeps one of each. Electing a leader would add a component that can be wrong about itself.

Advancing takes two steps on a standalone server, writing the occurrences and moving the cursor, and a process can die
between them. So the window being worked on is written down first. Whoever comes next finds it and repeats the same ids.

## Cron is wall-clock time, Every is elapsed time

`Cron` answers "every day at nine in this city", and its zone is a required argument, because the default zone of a
container is nobody's intention. A time that a clock change skips runs at the first valid instant after the gap; a time
that happens twice runs once, at the earlier instant.

That last rule would silence a five-minute cron for an hour every autumn. `Every` exists for frequency: it counts real
minutes and has no zone.

Missed occurrences are a decision of the schedule: `Skip`, `Once` or `All`. Polling is always a little late, so an
occurrence within the grace period is not missed, only late.

## A name is a contract between versions

Two versions of an application share one queue during a deployment. An errand has a name that somebody wrote down, not
the name of a class, and a Runner touches only the names it has handlers for. A run it does not know is neither claimed
nor failed nor buried.

A payload that cannot be decoded goes straight to dead: the ninth try would fail like the first.

## A second effect interface

`mongo4s` has its own `Effect`, and `errand4s` has another, so an application imports both. The Runner has to start
fibers and cancel them one by one, which the interface of mongo4s does not offer, and `errand4s-core` depends on
nothing, so it cannot borrow one. `Effect` has nine abstract members, and one import per runtime supplies them.

## The store is an interface

`Errands` describes outcomes such as "take up to five", and not queries. `errand4s-testkit` has a second
implementation in memory, and `ConformanceSuite` checks both against the same rules. It is how the in-memory store
earns the right to stand in for MongoDB in a test, and what a store for another database would have to pass.

## Deliberately not done

* **Exactly once.** See above.
* **Change streams.** Polling is correct on its own and works on a standalone server. A change stream would make an
  idle queue react sooner, at the price of reconnecting, resuming, and a second path to test.
* **A limit across the cluster.** `concurrent` is per Runner. A global limit needs its own leases, with their own ways
  to fail.
* **Priorities, ordering, workflows, batches, a web UI.** Each is a product of its own.
