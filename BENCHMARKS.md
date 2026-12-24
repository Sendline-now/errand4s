# Benchmarks

[← back to the README](README.md)

What `errand4s` costs next to JobRunr and next to a queue written by hand on the plain MongoDB driver, what the
in-memory store and the payload codecs cost, and which runtime is the fastest. Every number here is the time or the
memory of **one operation, so lower is better**. The only exception is runs per second, where higher is better.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="benchmarks/charts/drain-dark.svg">
  <img src="benchmarks/charts/drain-light.svg" width="480" alt="Running 1,000 empty jobs on MongoDB: with 1 slot the plain driver loop takes 2.30 s, errand4s 2.81 s and JobRunr 3.30 s; with 8 slots 0.47 s, 0.78 s and 0.95 s">
</picture>

* **With one slot errand4s runs 1,000 jobs in 2.8 s, and JobRunr in 3.3 s.** The plain driver loop takes 2.3 s.
* **With 8 slots errand4s takes 0.78 s, and JobRunr 0.95 s.** The plain loop takes 0.47 s.
* **A job enqueued in the same process starts after 10 ms with errand4s, and after 2.6 s with JobRunr** (medians),
  which looks for work every 5 seconds at most.
* **Enqueueing one job costs 1.6 ms,** as much as with JobRunr within the error, and half a millisecond more than a
  bare insert. **JobRunr is ahead on a batch and on a repeat:** 100 jobs take 3.3 ms against 4.1 ms in one
  `enqueueAll`, and a key that is already queued 0.15 ms against 1.4 ms.

On this page:

* [errand4s, JobRunr and a plain driver loop](#errand4s-jobrunr-and-a-plain-driver-loop)
* [Two errands in one Runner](#two-errands-in-one-runner)
* [The in-memory store](#the-in-memory-store)
* [Payload codecs](#payload-codecs)
* [Choosing a runtime](#choosing-a-runtime)
* [Getting the most out of errand4s](#getting-the-most-out-of-errand4s)
* [How it was measured](#how-it-was-measured)

## errand4s, JobRunr and a plain driver loop

All three keep their jobs in the same MongoDB, a one-node replica set on the same machine, and write with the
`majority` write concern. They carry the same payload: a letter to send, with twelve fields, a recipient of three
fields and a list of three tags. The handler does nothing, so what is measured is the queue itself.

* **errand4s** runs on cats-effect with its defaults: the payload is BSON written by a derived `WireCodec`, the Runner
  polls every second when it has nothing to do, and a lease lasts 30 seconds.
* **[JobRunr](https://www.jobrunr.io) 9.1.1** is the best-known JVM library for background jobs that has a MongoDB
  store. It is used through its typed `JobRequest` API, with its MongoDB storage provider on the synchronous Java driver
  and its Jackson mapper. The payload is a Java class with the same fields; JobRunr stores it as JSON text inside its
  job document, which is its only format. Its poll interval is set to 5 seconds, the shortest it accepts on MongoDB; the
  default is 15.
* **The plain driver loop** is the least work a queue on MongoDB can do: an insert to enqueue, a `findOneAndUpdate` on an
  index to claim, and an update to mark the job done, on the synchronous Java driver with a codec written by hand. It
  has no retries, no lease renewal, no schedules and no way to see what happened. The difference between its column and
  another one is the cost of that library's features.

### Enqueueing

* **Enqueue one job.** One call, one job.
* **Enqueue 100 jobs.** errand4s sends them in one `enqueueAll`, which is one `insertMany` after it reads the server's
  time. JobRunr saves them with one call to its store, and the plain loop sends one `insertMany`.
* **Enqueue a key that is already queued.** The same key, or the same id for JobRunr, while that job still waits.
  Nothing new may be written. errand4s answers `AlreadyQueued` from one upsert, the plain loop sends an upsert that a
  unique index guards, and JobRunr tries to save the job and skips it when the id exists.
* **Enqueue with one insert in a transaction.** The outbox: the application inserts a letter and enqueues the job that
  sends it in the same MongoDB transaction, so either both are written or neither. JobRunr cannot join the
  application's transaction, so it has no number here.

Time:

<!-- report:enqueue-time -->

| Operation | Plain driver | **errand4s** | JobRunr |
| --- | ---: | ---: | ---: |
| Enqueue one job | 1.09 ms | 1.57 ms | 1.74 ms |
| Enqueue 100 jobs | 2.11 ms | 4.08 ms | 3.26 ms |
| Enqueue a key that is already queued | 0.15 ms | 1.40 ms | 0.15 ms |
| Enqueue with one insert in a transaction | 1.38 ms | 2.61 ms | — |

<!-- /report -->

Memory allocated in the JVM:

<!-- report:enqueue-memory -->

| Operation | Plain driver | **errand4s** | JobRunr |
| --- | ---: | ---: | ---: |
| Enqueue one job | 21.1 KB | 76.1 KB | 31.3 KB |
| Enqueue 100 jobs | 0.40 MB | 2.35 MB | 1.36 MB |
| Enqueue a key that is already queued | 27.6 KB | 78.3 KB | 49.8 KB |
| Enqueue with one insert in a transaction | 53.3 KB | 131 KB | — |

<!-- /report -->

One job costs errand4s 0.5 ms more than a bare insert. JobRunr's 1.74 ms has an error of a quarter in this run, so
read the two as equal. An errand4s enqueue is one upsert that also decides whether the job is new, which the server
takes longer to do than an insert. A key that is already queued costs as much as a new job, because errand4s counts
the repeat on the waiting job, and that is a write; the plain loop and JobRunr write nothing then and answer in
0.15 ms. A hundred jobs take 4.1 ms with `enqueueAll`, a quarter more than JobRunr and 2 ms more than a bare
`insertMany`: one more round trip for the server's time, and documents with more fields. A transaction with one insert
and one enqueue takes 2.6 ms, 1.2 ms more than the same transaction with two plain inserts.

### Running jobs

1,000 jobs wait in the queue, and a worker with 1 or with 8 slots runs them. A slot is a handler that can run at the
same time as the others: `concurrent` in errand4s, a worker in JobRunr, a thread in the plain loop. The clock starts
when the first handler starts and stops when the store reports all 1,000 jobs done, so the start of the worker and its
first poll are left out. [The next table](#from-an-enqueue-to-the-handler) measures that wait.

<!-- report:drain -->

| Queue | 1 slot | Runs per second | 8 slots | Runs per second |
| --- | ---: | ---: | ---: | ---: |
| Plain driver | 2.30 s | 434 | 474 ms | 2,108 |
| **errand4s** | 2.81 s | 356 | 782 ms | 1,279 |
| JobRunr | 3.30 s | 303 | 948 ms | 1,055 |

<!-- /report -->

With one slot errand4s runs 356 jobs a second, JobRunr 303 and the plain loop 434. errand4s sends the same two
requests for every job as the plain loop, a claim and an outcome, and each of them does more on the server: they use
the server's clock, count attempts and guard the lease. That is the half millisecond a job between the two. With 8
slots the plain loop is 1.6 times as fast as errand4s, and errand4s 1.2 times as fast as JobRunr. A Runner claims a
job for every free slot at the same time, and a handler that finishes wakes it at once.

### From an enqueue to the handler

A worker with one slot waits with nothing to do. The benchmark waits a random time up to one poll interval, so that
the enqueue does not always arrive at the same moment of the worker's cycle, then enqueues one job and stops the clock
when the handler starts. Each line is 90 such jobs.

* **Enqueued in the same process.** `enqueueAuto` wakes the Runners that use the same store value in this process, and
  a Runner that waits is woken at once.
* **Enqueued by another process.** Another store value, which is what a job from another service, or from another copy
  of this one, looks like. The Runner finds it at its next poll, after `pollEvery`, one second by default.
* **JobRunr** finds the job at its next poll, every 5 seconds here.

The plain loop has no number here: its wait is whatever interval its author chose.

<!-- report:pickup -->

| Queue | Mean | Median | 90th percentile | Slowest |
| --- | ---: | ---: | ---: | ---: |
| **errand4s**, enqueued in the same process | 10.5 ms | 10.1 ms | 12.2 ms | 22.0 ms |
| **errand4s**, enqueued by another process | 497 ms | 495 ms | 866 ms | 981 ms |
| JobRunr | 2.37 s | 2.57 s | 4.29 s | 4.99 s |

<!-- /report -->

In the same process the median wait is 10 ms and the slowest 22 ms: the enqueue itself, the wake-up, and a poll that
ends with the claim. From another process it is 0.5 s, half of `pollEvery`, and never more than about one second.
JobRunr's median is 2.6 s and its slowest 5.0 s, which is its 5-second poll.

### What to take from it

* **errand4s is ahead of JobRunr on the wait before a job starts,** by seconds. A Runner polls every second by default
  and is woken by an enqueue in the same process, where JobRunr polls MongoDB every 5 seconds at the shortest.
* **It runs more jobs a second than JobRunr,** 17% more with one slot and 21% more with 8, and fewer than a loop on the
  plain driver that does none of the bookkeeping: 18% fewer with one slot and 39% fewer with 8.
* **JobRunr is ahead where nothing or little has to be written:** a key that is already queued, 0.15 ms against 1.4 ms,
  and a batch of a hundred, 3.3 ms against 4.1 ms.
* **Most of the time is the database.** The plain loop, which does almost nothing else, takes 2.3 ms a job with one
  slot, and every write here waits for the `majority` write concern.
* **A network adds the same round trip to every request.** Here the server is on the same machine. errand4s sends as
  many requests per job as the plain loop, so the gap between them should not grow. A hundred single enqueues would
  grow it, which is what `enqueueAll` is for.

### Libraries that are not here

* **db-scheduler** works on relational databases through JDBC. It has no MongoDB store of its own.
* **Quartz** keeps its jobs in memory or through JDBC. MongoDB job stores for it are separate projects outside Quartz.
* **Spring Batch** runs batch jobs made of steps. It is not a queue of small jobs.
* **ShedLock** only makes sure that a scheduled task runs on one node at a time. It has no queue.
* **JobRunr Pro** is the paid edition of JobRunr. The free edition is measured.

We know of no maintained Scala library for jobs on MongoDB to compare with.

## Two errands in one Runner

One Runner can handle several errands, each with its own slots. A Runner with one errand claims as soon as a slot is
free. With more than one, each poll first asks the server for its time and which errands have work, so that it does not
try to claim for every errand in turn. That is two more requests before every claim.

This measures what they cost: 1,000 jobs of one errand, as above, in a Runner that handles only that errand and in a
Runner that also handles a second errand with nothing to do. errand4s on cats-effect.

<!-- report:two-errands -->

| Runner | 1 slot | Runs per second | 8 slots | Runs per second |
| --- | ---: | ---: | ---: | ---: |
| One errand | 3.41 s | 293 | 0.91 s | 1,094 |
| Beside an idle errand | 3.51 s | 285 | 1.15 s | 872 |

<!-- /report -->

With 1 slot there is no difference to speak of: 3.51 s beside an idle errand and 3.41 s alone, well inside the error.
With 8 slots the busy errand takes 1.15 s instead of 0.91 s, about a quarter longer. These are 5 samples from one JVM,
which vary by a fifth, so read the quarter as rough. The first tip below avoids it.

## The in-memory store

`InMemoryErrands` from `errand4s-testkit` keeps the jobs in a map and follows the same rules as the MongoDB store. Its
numbers show how much of the time above is the database and how much is errand4s. Both on cats-effect.

<!-- report:stores -->

| Operation | MongoDB: time | MongoDB: memory | In memory: time | In memory: memory |
| --- | ---: | ---: | ---: | ---: |
| Enqueue one job | 1.57 ms | 76.1 KB | 30.2 µs | 9.62 KB |
| Enqueue 100 jobs | 4.08 ms | 2.35 MB | 205 µs | 881 KB |
| Enqueue a key that is already queued | 1.40 ms | 78.3 KB | 25.3 µs | 1.17 KB |
| Run 1,000 jobs, 1 slot | 2.81 s | — | 141 ms | — |
| Run 1,000 jobs, 8 slots | 782 ms | — | 48.6 ms | — |

<!-- /report -->

With the in-memory store an enqueue takes 30 µs instead of 1.57 ms, and 1,000 jobs on one slot 0.14 s instead of
2.8 s. So about 98% of an enqueue and 95% of a run is the database.

The in-memory store is meant for tests. It finds a key or the next job by going through every run it holds, so it
slows down as runs pile up, and it is not measured in a transaction.

## Payload codecs

The payload codec writes the letter to BSON when it is enqueued and reads it back before the handler runs. There is
no server in this part. The letter is the one above: twelve fields, a recipient and three tags.

<!-- report:codecs -->

| Codec | Write: time | Write: memory | Read: time | Read: memory |
| --- | ---: | ---: | ---: | ---: |
| Hand-written code | 167 ns | 1.60 KB | 76.9 ns | 368 B |
| **WireCodec** | 347 ns | 2.21 KB | 420 ns | 1.52 KB |
| medeia | 552 ns | 5.01 KB | 222 ns | 1.96 KB |

<!-- /report -->

* **Hand-written code** builds the `BsonDocument` field by field. It is the practical limit.
* **`WireCodec`** is what `derives WireCodec` gives you, the default codec of errand4s.
* **medeia** is a BSON library that mongo4s turns into a `BsonDocumentCodec`.

`WireCodec` writes the letter in two thirds of medeia's time, and reads it in nearly twice medeia's time. The payload
is read from the run's document, which the driver has already parsed into a tree, and medeia works on that tree;
`WireCodec` is made for bytes and reads the tree through an adapter. Either way it is about half a microsecond, against 1.6 ms for an enqueue.

## Choosing a runtime

The API is the same on all four, so this is a choice between effect systems and not between features. The same
operations as above, on MongoDB.

Time:

<!-- report:runtimes-time -->

| Operation | cats-effect | ZIO | rapid | Kyo |
| --- | ---: | ---: | ---: | ---: |
| Enqueue one job | 1.57 ms | 1.58 ms | 1.63 ms | 2.20 ms |
| Enqueue 100 jobs | 4.08 ms | 4.31 ms | 4.71 ms | 4.11 ms |
| Enqueue a key that is already queued | 1.40 ms | 1.38 ms | 1.36 ms | 1.74 ms |
| Enqueue with one insert in a transaction | 2.61 ms | 2.51 ms | 2.20 ms | 2.52 ms |

<!-- /report -->

Running 1,000 jobs:

<!-- report:runtimes-drain -->

| Runtime | 1 slot | Runs per second | 8 slots | Runs per second |
| --- | ---: | ---: | ---: | ---: |
| cats-effect | 2.81 s | 356 | 782 ms | 1,279 |
| ZIO | 2.80 s | 357 | 835 ms | 1,197 |
| rapid | 2.85 s | 351 | 804 ms | 1,243 |
| Kyo | 3.36 s | 298 | 890 ms | 1,124 |

<!-- /report -->

Memory allocated in the JVM:

<!-- report:runtimes-memory -->

| Operation | cats-effect | ZIO | rapid | Kyo |
| --- | ---: | ---: | ---: | ---: |
| Enqueue one job | 76.1 KB | 76.5 KB | 75.9 KB | 79.0 KB |
| Enqueue 100 jobs | 2.35 MB | 2.35 MB | 2.33 MB | 2.35 MB |
| Enqueue a key that is already queued | 78.3 KB | 78.4 KB | 77.9 KB | 80.9 KB |
| Enqueue with one insert in a transaction | 131 KB | 133 KB | 132 KB | 149 KB |

<!-- /report -->

* Enqueueing one job costs 1.6 ms on cats-effect, ZIO and rapid, and 2.2 ms on Kyo. A hundred jobs take 4.1 to 4.7 ms,
  with errors of up to a half on ZIO and rapid, so read them as equal.
* cats-effect, ZIO and rapid run 1,000 jobs on one slot in 2.8 s, and Kyo in 3.4 s. On 8 slots the four take 0.78 to
  0.89 s.
* If your application already uses a runtime, stay with it: these differences are smaller than the gaps between the
  queues above.

## Getting the most out of errand4s

* **Give a busy errand its own Runner.** A Runner with two errands asks which have work before every claim, two more
  requests per job; see [Two errands in one Runner](#two-errands-in-one-runner). Two Runners on the same store do not.
* **Wake the Runner after a transaction.** A job enqueued in a transaction waits for the next poll, because errand4s
  does not learn when the transaction commits. Call `LocalWakeup.signal(errands)` after `withTransaction` returns, as
  [Transactions](docs/transactions.md#side-effects-must-stay-outside) shows.
* **Shorten `pollEvery` only as far as you need.** A job from another process waits up to one `pollEvery`. An idle
  Runner with one errand sends two small requests per poll, and one with more errands three, so every copy of a service
  that polls each 100 ms sends 20 to 30 requests a second to an empty queue.
* **Enqueue many jobs with `enqueueAll`.** A hundred single enqueues are a hundred round trips; one `enqueueAll` is
  two.
* **Raise `concurrent` for short jobs.** One poll claims a job for every free slot, so more slots share the cost of a
  poll.

## How it was measured

Measured with [JMH](https://github.com/openjdk/jmh) on December 19, 2026, on errand4s 0.4.0, in one run. The code is in
[benchmarks](benchmarks/src/main/scala/errand4s/benchmarks) for the codecs and the letter, and in
[benchmarks/client](benchmarks/client/src/main/scala/errand4s/benchmarks) for everything that talks to MongoDB:
`EnqueueBenchmark` and `TransactionBenchmark` for enqueueing, `DrainBenchmark` for running jobs, `PickupBenchmark` for
the wait before the handler, `TwoErrandsBenchmark` for two errands in one Runner and `PayloadCodecBenchmark` for the
codecs.

* Enqueueing and the codecs are the mean time of one call, from one thread, on a connection that is already open:
  3 JVMs with 5 iterations each after a warmup. Their memory is what the JVM allocates for one call, measured by JMH's
  GC profiler.
* Running jobs and the wait before the handler cannot be repeated thousands of times a second, so they are measured
  one at a time in JMH's single-shot mode, and each sample fills the queue or waits at random first, outside the clock.
  Running 1,000 jobs is the mean of 2 JVMs with 10 samples each, the wait before the handler 3 JVMs with 30 samples
  each, and two errands in one Runner 1 JVM with 5 samples. They have no memory column, because JMH would also count
  the setup that fills the queue.
* Before measuring, each benchmark checks every queue: that it holds the jobs it was given, that a repeated key adds
  nothing, that a transaction writes both documents, and that the handler receives the letters that were sent.
* The memory is what the client side allocates in the JVM. It leaves out the server.
  Memory is in decimal units: 1 KB is 1,000 bytes.
* MongoDB and the JVM run in two containers that share a loopback interface, on separate CPU sets.

For enqueueing, JMH's 99.9% error is 13% of the score in the median in this run, a quarter for JobRunr's single
enqueue, and up to a half for a hundred jobs on ZIO and rapid. In a transaction it is 4% in the median. The
single-shot samples: 6% in the median for running 1,000 jobs, and about a fifth for the wait before the handler and for
two errands in one Runner. Read smaller differences as none.

| | |
| --- | --- |
| Machine | Intel Core i7-13700KF, Ubuntu 24.04 in WSL 2 with 31 GB of memory |
| MongoDB | 8.2.12, a one-node replica set, 2 GB cache |
| JVM | Temurin 25.0.5.1, G1, a 1 GB heap |
| Libraries | mongo4s 7.1.0, Java driver 5.17.0, JobRunr 9.1.1, Jackson 2.23.1, medeia 1.0.10 |
| Runtimes | cats-effect 3.7.1, ZIO 2.1.28, rapid 2.10.0, Kyo 1.0.0-RC7 |

### Reproducing the run

It needs Linux, JDK 25, sbt, Docker, Python 3 and curl. The [runner](benchmarks/run-linux.sh) starts a disposable
MongoDB replica set and stops it at the end.

```bash
SMOKE=1 bash benchmarks/run-linux.sh                    # a few minutes: checks the setup
bash benchmarks/run-linux.sh                            # everything, about an hour and a half
SUITES="Enqueue Drain" bash benchmarks/run-linux.sh     # only these suites
python3 benchmarks/report.py target/jmh-<date> --write BENCHMARKS.md README.md
```

The last line fills the tables of this page and of the README and draws the charts. `SMOKE=1` with `SUITES` runs those
suites once each, quickly. `PARAMS="-p stack=floor,errand4s-cats"` limits a run to some of the queues. By default the
JVM takes CPUs 0–15 and MongoDB 16–23. On a smaller machine set `JVM_CPUS` and `DB_CPUS` to two sets that do not
overlap.
