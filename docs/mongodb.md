# MongoDB

[← back to the README](../README.md) · [all guides](README.md)

`MongoErrands` implements `Errands[F, Tx]` for MongoDB. Core knows nothing about BSON or MongoDB; the
`errand4s-mongo4s` module owns the drivers, the documents, the indexes and the compare-and-set operations.

```scala
val config = MongoErrandsConfig.default
  .withRetention(7.days)
  .withDeadRetention(30.days)
  .withDropPayloadOnFinish

val store: MongoErrands[IO, CatsStream[IO]] =
  MongoErrands.create[IO, CatsStream[IO]](database, config).unsafeRunSync()
```

`create` is effectful: it sends `hello`, checks the server version, creates the indexes and returns the store.
`MongoErrands[F, S]` extends `Errands[F, ClientSession]`; its `Encoded` type is `org.bson.BsonValue`.
`MongoErrandsConfig` has a private constructor: start from `MongoErrandsConfig.default` and change one setting per
`with…` method, so a later setting does not break your code. The same settings can also be passed as named
arguments to `create`. A negative `retention` or `deadRetention`, or an empty collection name, throws
`InvalidConfiguration`. `retention = 0` is accepted: TTL may remove a finished or cancelled run at its next pass.
Without `withDeadRetention` (the default) dead runs stay until an operator removes them. `withDropPayloadOnFinish`
removes the payload from a `done` document; the id, state and timestamps remain until retention.

* [Requirements](#requirements)
* [Collections and documents](#collections-and-documents)
* [Payload codecs](#payload-codecs)
* [Atomic operations](#atomic-operations)
* [Server time and `$literal`](#server-time-and-literal)
* [Indexes](#indexes)
* [Measured query plans](#measured-query-plans)
* [No replica set vs replica set](#no-replica-set-vs-replica-set)
* [Versions](#versions)
* [Duplicate keys and retries](#duplicate-keys-and-retries)

## Requirements

* MongoDB **6.0 or newer**. The partial unique index uses `$in` in its filter; MongoDB added that in 6.0. The
  aggregation-pipeline updates and `$$NOW` need 4.2+, so 6.0 is the binding floor. `MongoErrands.create` checks
  `maxWireVersion >= 17` and raises `UnsupportedMongoVersion` otherwise. The integration tests run on 6.0 and 8.2.
* mongo4s 7.2.1 and the official reactive-streams driver (brought by mongo4s).
* A replica set or sharded cluster for `client.withTransaction`; everything else also works on a standalone
  server. See [Transactions](transactions.md#standalone-mongodb).

## Collections and documents

Two collections, configurable names, one document per run and one per schedule.

A run document:

```json
{
  "_id": "0193d1e2-7f3a-7b10-8b3c-6e9a2d1f4c55",
  "name": "send-letter",
  "payload": { "to": "user@example.com", "template": "welcome" },
  "state": "pending",
  "runAt": { "$date": "2026-12-17T09:00:00.000Z" },
  "createdAt": { "$date": "2026-12-17T08:00:00.000Z" },
  "attempts": 0,
  "maxAttempts": 8,
  "retry": { "kind": "exponential", "initialMs": 60000, "factor": 2.0, "maxMs": 21600000, "jitter": 0.5 },
  "leaseToken": 0,
  "retentionMillis": 604800000,
  "nonce": "0193d1e2-7f3a-7c44-9d1e-2b7a90c3e811",
  "enqueues": 1,
  "key": "feed:42"
}
```

| Field | Notes |
| --- | --- |
| `_id` | a string and the public `Run.id`. Ordinary enqueue uses a time-ordered UUIDv7 generated in the application; a scheduled occurrence uses `sched:<scheduleId>:<epochMillis>` |
| `name` | the stable errand name |
| `payload` | the store's `Encoded` value, `BsonValue`; never indexed, never logged |
| `state` | `pending`, `running`, `done`, `dead` or `cancelled` |
| `runAt` | when a pending run becomes claimable; kept after the run leaves pending |
| `createdAt` | enqueue time (`enqueuedAt` in `Run`) |
| `attempts`, `maxAttempts`, `retry` | the snapshot: attempts is incremented on claim; the retry policy is stored with the run |
| `leaseToken` | 0 from creation, incremented on every claim; never reused |
| `key` | optional dedupe key |
| `strictKey` | the key again, written only by an errand in `KeyScope.PendingAndRunning`; covered by `unique_key_strict` |
| `retentionMillis` | how long the run is kept after it finishes or is cancelled: the errand's `withRetention`, else the store's `retention` |
| `nonce` | a random value written by the enqueue that created the document; an enqueue that reads back its own nonce created the run |
| `enqueues` | how often the run was enqueued while the document existed, the first time included |
| `owner`, `leaseUntil`, `startedAt` | only while running; `owner` is `hostname:pid:random`, for debugging |
| `lastError` | `{ kind, message }` for a failure/abandoned/cancelled reason; kept in the database, not in default logs |
| `finishedAt`, `expiresAt` | done/cancelled have both; dead has `finishedAt`, and `expiresAt` only when `deadRetention` is set; `expiresAt` is the TTL field |

A schedule document:

```json
{
  "_id": "weekly-digest",
  "errandName": "digest",
  "payload": {},
  "rule": { "kind": "cron", "expression": "0 9 * * MON", "zone": "Asia/Qyzylorda" },
  "missed": "once",
  "retry": { "kind": "exponential", "initialMs": 60000, "factor": 2.0, "maxMs": 21600000, "jitter": 0.5 },
  "maxAttempts": 8,
  "retentionMillis": 3600000,
  "nextAt": { "$date": "2026-12-21T04:00:00.000Z" },
  "pendingWindow": {
    "from": { "$date": "2026-12-14T04:00:00.000Z" },
    "through": { "$date": "2026-12-17T09:00:00.000Z" },
    "graceMs": 60000
  }
}
```

`pendingWindow` is absent except while an advance is in flight. `retentionMillis` is there only when the errand
sets `withRetention`; each occurrence gets it, or the store's `retention` without it. An `Every` rule is
`{ "kind": "every", "intervalMs": 300000 }`. `zone` is the IANA id, never an offset. `_id` is the schedule id.

`MongoErrands` exposes `database`, `runsCollectionName`, `schedulesCollectionName`, `keyScope`, `retention`,
`deadRetention`, `dropPayloadOnFinish`, `supportsTransactions` and `maxWireVersion` as vals. `database` is the mongo4s `MongoDatabase[F, S]`, so
`database.underlying` reaches the driver.

## Payload codecs

`MongoInstances.given` provides `Codec[A, BsonValue]` from any of mongo4s's codecs, in this priority order:

* `BsonDocumentCodec[A]` — first: a case class with `derives BsonDocumentCodec` or a medeia/zio-bson/calypso codec,
  encoded to a document;
* `WireCodec[A]` — second: mongo4s's own derived codec (`derives WireCodec`), converted through `toBsonCodec`;
* `BsonCodec[A]` — last: an encoder/decoder over `BsonValue`.

The priority decides how a payload is stored when more than one applies: a type with both `BsonDocumentCodec` and
`WireCodec` is written by `BsonDocumentCodec`. Add a `BsonDocumentCodec` in the companion when that is the format
you mean; do not rely on source-order imports. `unitCodec` is provided for `Unit`
(digest-style errands). Encoding errors become `CodecException`; a decoding error on the worker side becomes
`FailureKind.Decode` and the run is dead immediately — no retries. A breaking payload change therefore should
use a new errand name (`send-letter.v2`) so an old copy does not know the name and leaves the document alone;
a copy that knows the name but cannot decode dead-letters it.

## Atomic operations

The store never reads a run and then writes it from core. Every state change is one atomic operation on one
document.

* **Claim a pending run** — one `findOneAndUpdate` with sort `{runAt: 1, _id: 1}`, return-after, on the partial
  pending index. A `take` for several free slots sends that many claims at the same time. Each claim is atomic, so no
  two of them get the same run, and one that finds nothing just returns nothing:

  ```javascript
  { state: "pending", name: { $in: names },
    $expr: { $and: [ { $lte: ["$runAt", "$$NOW"] },
                     { $lt: ["$attempts", "$maxAttempts"] } ] } }
  ```

  updated by an aggregation pipeline setting `state = running`,
  `attempts = $add[$attempts, 1]`, `leaseToken = $add[$ifNull[$leaseToken, 0], 1]`, `owner`,
  `leaseUntil = $$NOW + leaseMs`, `startedAt = $$NOW`.
* **Claim an expired lease** — the same update with `state: "running"`,
  `leaseUntil <= $$NOW`, `attempts < maxAttempts`, sort `{leaseUntil: 1, _id: 1}`, on the partial lease index.
  `take` tries expired leases first only when `includeExpired` is true, then pending runs.
* **`extend`** — filter `{_id, state: "running", leaseToken}`; set `leaseUntil = $$NOW + by`. Expiry is not in
  the filter.
* **`finish`** — the same token filter; set `done`, `finishedAt = $$NOW`, `expiresAt = $$NOW + retentionMillis`, unset
  `owner`, `leaseUntil`, and `payload` with `dropPayloadOnFinish`.
* **`fail`** — the same filter; `retryIn = Some(d)` sets pending and `runAt = $$NOW + d`, clears the lease and
  stores `lastError`; `None` sets dead with `finishedAt` and `lastError`, and `expiresAt = $$NOW + deadRetention`
  only when `deadRetention` is set.
* **`returnNow`** — the same filter; pending, `runAt = $$NOW`, unset lease fields, and
  `attempts = max(0, attempts - 1)` in the same pipeline.
* **`reap`** — one `updateMany` for expired running runs with `attempts >= maxAttempts` whose name is in the
  known set; becomes dead with `lastError.kind = "abandoned"`, with the same `expiresAt` rule as `fail`. No
  `onDead` callback runs for these runs; `RunnerEvent.Abandoned(count)` reports them.
* **`actionable`** — one `distinct("name", ...)` over pending due runs (and, when `includeExpired`, expired running
  runs), using a literal server-time date fetched by `now`.
* **Enqueue** — one `findOneAndUpdate(..., upsert: true)` with an aggregation-pipeline update. `createdAt = $$NOW`
  and `runAt = $$NOW + afterMs` are computed by the server. Without a key the filter is the `_id`, fresh or chosen
  by the caller; with a key it matches the run allowed by `KeyScope` on `(name, key)`. Every field is written with
  `$cond` on the absence of `createdAt`, so a matched document keeps all its values and only has its `enqueues`
  incremented, while a new one gets the new values and the call's `nonce`. The call created the run if and only if
  the returned document carries its own nonce. With both a caller id and a key, the id is tried first with a plain
  update of `enqueues`; only when no document has that id does the keyed upsert run. The increment makes a claim
  of the run wait for the commit of the transaction around the enqueue.
* **`cancel`** — one conditional `findOneAndUpdate` by `_id` from pending/running/dead to cancelled with
  `finishedAt` and `expiresAt`. Changing state out of running invalidates the token.
* **`retryDead`** — one conditional `findOneAndUpdate` from dead to pending, `attempts = 0`, `runAt = $$NOW`,
  clears `finishedAt`/`expiresAt`/lease fields, keeps `lastError`. A duplicate key on the partial unique index is
  returned as `Change.KeyConflict`; nothing changes.
* **`inspect`** — `find({_id}).first()`.

Every write is one document; there is
no multi-document state transition in the worker path.

## Server time and `$literal`

All eligibility checks and lease times are evaluated by MongoDB, with `$$NOW` in the pipeline or a server time
read from `hello.localTime` for `now` and for schedules. The application's wall clock is never authoritative:
an application clock off by an hour does not change lease expiry or due runs.

`enqueue` and `after` use an aggregation-pipeline upsert because a plain insert or `$setOnInsert` stores the
literal string `"$$NOW"` in a field (`$setOnInsert` does not evaluate aggregation expressions). In a pipeline a
string beginning with `$` is an expression, so **every user-provided value is wrapped in `$literal`**: payload,
errand name, key, schedule expression/zone, error messages, and whole subdocuments such as `retry` and
`lastError`. A payload or failure whose text is `$state`, `$100` or `$$secret` is stored and returned
byte-for-byte; the `it` suite checks this. Occurrence documents use a classic `$setOnInsert` update with literal
BSON values (no expression parsing).

## Indexes

| Name | Key | Partial filter | Serves |
| --- | --- | --- | --- |
| `pending_by_kind` | `{name: 1, runAt: 1, _id: 1}` | `{state: "pending"}` | claim one kind, oldest first; per-kind counts |
| `pending_by_time` | `{runAt: 1, _id: 1}` | `{state: "pending"}` | oldest ready age, global ready count |
| `lease` | `{state: 1, name: 1, leaseUntil: 1, _id: 1}` | `{state: "running"}` | per-kind expired-lease reclaim scan |
| `dead_listing` | `{state: 1, finishedAt: -1, _id: 1}` | `{state: "dead"}` | stats dead count and unfiltered newest-first listing |
| `dead_by_name` | `{state: 1, name: 1, finishedAt: -1, _id: 1}` | `{state: "dead"}` | dead-letter listing for one errand name |
| `expiresAt` | `{expiresAt: 1}`, `expireAfterSeconds: 0` | none | TTL delete of done/cancelled after `retention`, and dead after `deadRetention` when set |
| `unique_key_pending` | `{name: 1, key: 1}` unique | `{state: "pending", key: {$exists: true}}` | default key scope |
| `unique_key_strict` | `{name: 1, strictKey: 1}` unique | `{state: {$in: ["pending", "running"]}, strictKey: {$exists: true}}` | strict key scope |
| `by_key` | `{name: 1, key: 1, createdAt: -1, _id: -1}` | `{key: {$exists: true}}` | `findByKey`; it holds finished runs with a key too, until the TTL removes them |
| `nextAt` (schedules) | `{nextAt: 1}` | none | due schedules |
| `_id_` | built in | | by-id operations |

Both `unique_key_pending` and `unique_key_strict` are created. The first enforces pending-only keys; the second
uses the separate `strictKey` field that only a run with `KeyScope.PendingAndRunning` writes, so one errand can
be strict while others in the same collection keep pending-only keys. The global `keyScope` is the default for
errands without `.withKeyScope(...)`. A collection from 0.1 in the strict scope has the index `unique_key_active`;
`create` builds the two new indexes beside it and then drops it (see
[COMPATIBILITY.md](../COMPATIBILITY.md#migration-from-010)). The indexes of the queue contain only live work, so
completed history does not slow it. TTL is asynchronous (the monitor runs about once a minute); correctness never
depends on TTL having run because the partial indexes exclude completed runs anyway. Dead documents have an
`expiresAt` only when `deadRetention` is set; otherwise they stay.

`MongoErrands.create` calls `createIndex` for every index. A same-name index with conflicting options makes the
driver reject the create; the store does not quietly continue with weaker uniqueness.

## Measured query plans

On 17 December 2026, on a standalone MongoDB 8.2.12, a scratch database with **1,001,028 documents** — 1,000,000
`done`, 1,000 due `pending`, 20 live running, 5 expired running, 3 dead — and this index set, before `by_key` was added, produced:

| Query | Plan | Index | Returned | Keys examined | Docs examined | ms |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| claim one kind, `$expr` + `$$NOW`, sort `runAt,_id`, limit 1 | `LIMIT → FETCH → IXSCAN` | `pending_by_kind` | 1 | 1 | 1 | 1 |
| oldest ready, `$expr` + `$$NOW` | `LIMIT → FETCH → IXSCAN` | `pending_by_time` | 1 | 1 | 1 | 0 |
| reclaim expired lease, `$expr` + `$$NOW` | `LIMIT → FETCH → IXSCAN` | `lease` | 1 | 1 | 1 | 0 |
| dead listing | `LIMIT → FETCH → IXSCAN` | `dead_listing` | 3 | 3 | 3 | 0 |
| `findAndModify` claim with pipeline update | `UPDATE → LIMIT → FETCH → IXSCAN` | `pending_by_kind` | 1 | 1 | 1 | 0 |

Collection size was 342 MB; total index size 13 MB (`_id_` 8 MB, the TTL index 4 MB, the partial indexes below
1 MB each). Two follow-ups from the same probe:

* `count` of all due pending runs with `$expr` + `$$NOW` fell back to `COLLSCAN` (1,000,001 docs examined, 330 ms)
  on 8.2.12. Counting with a literal date obtained from server `now` used `COUNT_SCAN` on `pending_by_time` and
  examined only pending entries. The metrics and `stats` therefore use a literal server date for counts, while
  claim queries use `$$NOW` in `$expr` (verified IXSCAN).
* With 100,000 delayed pending runs and none of them due, a claim reads **0 keys**.

## No replica set vs replica set

| | standalone | replica set / sharded cluster |
| --- | --- | --- |
| `enqueue` outside a transaction, all worker operations, keys, operations, TTL, schedules | yes | yes |
| `client.withTransaction { errands.enqueue(...) }` | no: `TransactionsUnavailable` | yes |
| job insert atomic with other application data | no | yes |

`MongoErrands.create` reads `hello`: `supportsTransactions` is true when `setName` exists or `msg == "isdbgrid"`.
Write concern on the two collections is `MAJORITY` by default. A write acknowledged by only one node can be lost
when the primary steps down; the durability guarantee is tied to the acknowledged write. Reads go to the primary;
a secondary can be stale. Change streams are not used.

## Versions

The compatibility rules for rolling deployments:

1. The errand name is the contract. Never derive it from a class or method name.
2. Old copies do not know a new name: `take`, `reap` and schedule ticks are filtered to the names a copy handles,
   so it leaves those documents alone.
3. Compatible payload changes can share a name if both versions' codecs decode both shapes. A breaking change
   uses a new name (`send-letter.v2`). An old copy that knows the name but cannot decode the payload
   dead-letters it with `FailureKind.Decode` instead of retrying.
4. Retry policy is snapshotted in the run document at enqueue. Different handler versions on the same run see
   the same attempts and delays. `concurrent` limits are local to each Runner and may differ during a rollout.
5. Dead runs from an old name remain visible to operators; a new version can list/retry/cancel them without
   handling that name. Retrying a dead run of an unknown name leaves it pending for a copy that knows it.
6. Schedule definitions are upserted by whichever copy registers them; cursors are kept when the definition is
   unchanged; deterministic occurrence ids make many copies ticking safe.

## Duplicate keys and retries

Two expected operations must not turn into an aborted transaction:

* an enqueue with a key that already has a matching run, or with an id that already exists, is a matched update
  returning the existing document, not an insert followed by a caught `DuplicateKey`;
* a schedule tick writes occurrences with `$setOnInsert`, so replaying after a crash is a matched update.

A race between two concurrent upserts of the same new key or id can still produce a duplicate-key/write conflict. It is
handled outside a transaction by repeating the enqueue, up to ten times, and inside `client.withTransaction` it is left to
the driver's transaction retry (the body runs again). `MongoError` from mongo4s is not caught and swallowed by the
store beyond the cases explicitly documented here. See [Errors](errors.md).
