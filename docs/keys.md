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

The scope is a store-level setting, not a per-enqueue option: MongoDB enforces it with one unique partial index
whose partial filter differs between the two scopes. Changing the scope of an existing collection means dropping
the old unique index and letting startup create the other one; create a new database/collection or migrate in a
quiet period. In the in-memory store the same setting is a constructor argument.

## What enqueue returns

```scala
enum Enqueued:
  case Queued(runId: RunId)
  case AlreadyQueued(runId: RunId)
```

`Enqueued.id` gives the id in both cases. A duplicate enqueue does not change `runAt`, the payload or the retry policy of the existing run. It only counts itself in the `enqueues` field, and that write matters in a transaction: a worker cannot claim the waiting run until the commit, so its handler reads what the transaction wrote. In a transaction the upsert is matched rather than duplicate-keying, so an
ordinary "already queued" does not abort the transaction; a concurrent upsert race is left to the driver's
transaction retry, and outside a transaction the store repeats the upsert, up to ten times.

A schema-breaking payload change is not a reason to change the dedupe semantics: use a new errand name/version.
Two different errands with the same `String` key are unrelated unless they share the errand name.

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

The default `KeyScope.Pending` creates the unique partial index `unique_key_pending`:

```javascript
{ name: 1, key: 1 }  unique,
partialFilterExpression: { state: "pending", key: { $exists: true } }
```

The strict scope creates `unique_key_active` with
`partialFilterExpression: { state: { $in: ["pending", "running"] }, key: { $exists: true } }`.

The `$in` form requires MongoDB 6.0. `MongoErrands.create` creates the configured index and fails with a driver
index error if a same-named index has conflicting options; it does not silently run with weaker uniqueness. Keys
without a value are omitted from the document and are not in the index. The in-memory store implements the same
two scopes under its lock, and the shared [`ConformanceSuite`](testing.md) checks the scope rules against both
stores. A change of `keyScope` on an existing Mongo collection is rejected at startup with `IndexConflict` when the
other scope's unique index is still present; drop the old index first.
