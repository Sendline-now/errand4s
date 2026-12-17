# Roadmap

[← back to the README](README.md)

What `errand4s` does not cover yet, why, and what to do meanwhile. These are gaps, not known defects.

| | Why it is not here | Meanwhile |
| --- | --- | --- |
| **Waking up on a change stream** | Polling is correct on its own and works without a replica set. A change stream needs reconnecting, resuming, and a visible failure when it is not available | Shorten `pollEvery` |
| **Waking up after a commit** | A transaction's job is found by the next poll, because the library does not learn when your transaction commits | Call `LocalWakeup.signal(errands)` after `withTransaction` returns |
| **A concurrency limit across the cluster** | It needs its own leases and their recovery | `concurrent` × the number of copies is the upper bound |
| **Metrics per errand** | A label has to stay bounded, and errand names are the user's | `errands.statsByKind`, or your own metrics around a handler |
| **A store for another database** | The interface does not know about MongoDB, and `ConformanceSuite` is ready to check a second store | Only MongoDB and the in-memory store exist |
| **Priorities, ordering, workflows, batches** | Each changes what a queue promises | Separate errands with their own `concurrent` |

If you need one of these, open an issue and say what you are building.
