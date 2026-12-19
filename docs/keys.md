# Keys

[← back to the README](../README.md) · [all guides](README.md)

`key` is an optional deduplication label for one errand name. It answers "do not put a second copy of this work
in the queue while one is already there".

```scala
errands.enqueueAuto(
  refreshFeed(feed),
  after = 1.hour,
  key = s"feed:${feed.id}",
)
```

`key` accepts a `String` or an `Option[String]`; an empty string or `None` means no key. Keys are scoped to the
errand name: the same key on a different `Errand` is independent. A key is never interpreted or parsed by the
library.

* [The default: a pending key](#the-default-a-pending-key)
* [Strict mode: a running key blocks too](#strict-mode-a-running-key-blocks-too)
* [What enqueue returns](#what-enqueue-returns)
* [Caller-chosen ids](#caller-chosen-ids)
* [Many at once](#many-at-once)
* [When the key is released](#when-the-key-is-released)
* [How it is stored](#how-it-is-stored)

## The default: a pending key

`KeyScope.Pending` is the default. A second enqueue with the same errand name and key is a no-op **only while a
pending run with that key exists**. It returns `Enqueued.AlreadyQueued(existingId)`.

A run that is already `running` does not block a fresh pending run. This is deliberate: if the handler is working
with the data it read some time ago and a new edit arrives, refusing the enqueue would lose the edit. Instead:

1. the running run continues with its snapshot;
2. the new enqueue creates a pending run with the same key;
3. while that new run is pending, further enqueues return its id;
4. when the handler of the new run starts, it reads the latest data.

So the handler should read the current state, and not trust a payload written some time ago. A key means at most one
**waiting** copy, not at most one ever.

## Strict mode: a running key blocks too

```scala
MongoErrands.create[IO, CatsStream[IO]](database, keyScope = KeyScope.PendingAndRunning)
// or for the testkit:
InMemoryErrands[IO, Any](clock, keyScope = KeyScope.PendingAndRunning)
```

`KeyScope.PendingAndRunning` also treats a `running` run as owning the key: no new pending run is created until the
running one reaches `done`, `dead` or `cancelled`. Use it when two handlers for the same key must never overlap,
not only when the queue should not hold duplicates.

`KeyScope` is the default for the store. An individual errand can override it:

```scala
val strict = Errand[Letter]("send-letter").withKeyScope(KeyScope.PendingAndRunning)
```

MongoDB enforces the strict scope with a separate `strictKey` field and unique partial index
`unique_key_strict` over `pending` and `running`; pending-only runs do not write that field. Both scopes can
therefore live in one collection. Changing the store-level setting is allowed because both indexes coexist. A
collection created by 0.1 in the strict scope has the old `unique_key_active` index; `MongoErrands.create` replaces
it with the two new ones.

## What enqueue returns

```scala
enum Enqueued:
  case Queued(runId: RunId)
  case AlreadyQueued(runId: RunId, runState: RunState = RunState.Pending)
```

`Enqueued.id` gives the id in both cases, `Enqueued.state` gives the state of an existing run (a newly created run is
`Pending`), and `isNew` tells the two cases apart. A duplicate enqueue, by key or by id, does not change `runAt`, the payload or the retry policy of the existing run. It only counts itself in the `enqueues` field, and that write matters in a transaction: a worker cannot claim the waiting run until the commit, so its handler reads what the transaction wrote. In a transaction the upsert is matched rather than duplicate-keying, so an
ordinary "already queued" does not abort the transaction; a concurrent upsert race is left to the driver's
transaction retry, and outside a transaction the store repeats the upsert, up to ten times.

A schema-breaking payload change is not a reason to change the dedupe semantics: use a new errand name/version.
Two different errands with the same `String` key are unrelated unless they share the errand name.

## Caller-chosen ids

`enqueueAuto(submission, id = RunId("letter:42"))` (and the transactional `enqueue`) uses the id you provide. If
that id exists in **any** state (pending, running, done, dead or cancelled), nothing is added and the answer is
`AlreadyQueued(id, state)`. The existing run is not changed: its state, attempts, lease and payload stay as they
are. Many copies may enqueue the same id at the same moment; exactly one of them gets `Queued`. This is an
idempotent enqueue that does not need a replica set. The promise lasts as long as the retained run document: once
the TTL deletes it, the same id can be inserted again. The id is unique across all errands in the collection, so
ids should include the errand name when names are shared across kinds.

With both an id and a key, the id is checked first: an existing id answers `AlreadyQueued(id, state)` whatever its
key. Otherwise the key rule applies, and a pending run that holds the key answers `AlreadyQueued` with **its** id;
the id you gave is not stored.

An `EnqueueOptions` value carries the delay, key and id together:
`errands.enqueueAuto(submission, EnqueueOptions.default.withId(RunId("letter:42")).withKey("user:7"))`.

## Many at once

`enqueueAll` takes pairs of a submission and its `EnqueueOptions`, and `enqueueAllAuto` does the same outside a
transaction. Each entry follows the rules above, as if it were enqueued on its own and in list order: a key or an id
that appears twice in one list is queued once, and the second entry answers `AlreadyQueued` with the first one's id. An
empty list answers an empty list and writes nothing.

```scala
errands.enqueueAllAuto(feeds.map(feed => refreshFeed(feed) -> EnqueueOptions.default.withKey(s"feed:${feed.id}")))
```

On MongoDB an entry without a key or an id cannot find a run already queued, so these entries are inserted with one
`insertMany`, with the server's time read once for their `createdAt` and `runAt`. The entries with a key or an id are
one unordered bulk write of the same upserts a single enqueue sends, and those that found a run already queued are then
looked up in one read. An entry with both an id and a key is enqueued on its own after the bulk write, because the
id has to be checked before the key; so is an entry that lost a duplicate-key race, which is retried as a single
enqueue would be. In a transaction a race aborts the transaction instead, as it does for a single enqueue.

Outside a transaction a list is not written all or nothing. If the call fails, part of the list may already be queued,
so a list that will be retried should carry keys or ids: a retry then finds the entries that were written and queues
only the rest. Inside `client.withTransaction` the list commits or rolls back with the rest of the transaction.

## When the key is released

The unique partial index includes only the states named by the scope:

| Scope | States in the unique partial index |
| --- | --- |
| `KeyScope.Pending` | `pending` |
| `KeyScope.PendingAndRunning` | `pending`, `running` |

`done`, `dead` and `cancelled` are outside the index, so the key can be used again after terminal states. The key
is kept on the document for history. `retryDead(id)` moves a dead run back to pending; if another pending (or, in
strict scope, running) run currently holds the same name and key, the partial unique index rejects it and
`retryDead` returns `Change.KeyConflict` without changing the dead run. Calling `cancel` or finishing the
conflicting run first releases the key.

## How it is stored

Both indexes are created. `unique_key_pending` is the pending-only index:

```javascript
{ name: 1, key: 1 }  unique,
partialFilterExpression: { state: "pending", key: { $exists: true } }
```

The strict scope writes the same key to `strictKey` and is covered by `unique_key_strict` over
`{ name: 1, strictKey: 1 }` with
`partialFilterExpression: { state: { $in: ["pending", "running"] }, strictKey: { $exists: true } }`.

The `$in` form requires MongoDB 6.0. `MongoErrands.create` creates both indexes and fails with `IndexConflict` if a
same-named index has other options; it does not silently run with weaker uniqueness. Keys without a value are
omitted from the document and are not in the index. The in-memory store implements the same two scopes under its
lock, and the shared [`ConformanceSuite`](testing.md) checks the scope rules against both stores. A legacy
`unique_key_active` index from 0.1 is dropped after the new indexes exist.
