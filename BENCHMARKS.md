# Benchmarks

[← back to the README](README.md)

What `errand4s` costs next to JobRunr and next to a queue written by hand on the plain MongoDB driver, what the
in-memory store and the payload codecs cost, and which runtime is the fastest. Every number here is the time or the
memory of **one operation, so lower is better**. The only exception is runs per second, where higher is better.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="benchmarks/charts/drain-dark.svg">
  <img src="benchmarks/charts/drain-light.svg" width="480" alt="Running 1,000 empty jobs on MongoDB: with 1 slot the plain driver loop takes 2.54 s, errand4s 3.48 s and JobRunr 3.49 s; with 8 slots 0.49 s, 1.76 s and 1.13 s">
</picture>

* **With one slot errand4s runs 1,000 jobs as fast as JobRunr, in 3.5 s.** The plain driver loop takes 2.5 s.
* **With 8 slots JobRunr is faster: 1.1 s, against 1.8 s for errand4s** and 0.5 s for the plain loop.
* **A job enqueued in the same process starts after 38 ms with errand4s, and after 1.9 s with JobRunr** (medians),
  which looks for work every 5 seconds at most.
* **Enqueueing one job costs 1.40 ms**, a quarter more than a bare insert; JobRunr takes 1.26 ms. **100 jobs in one
  `enqueueAll` take 3.5 ms**, and 3.2 ms with JobRunr.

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
* **[JobRunr](https://www.jobrunr.io) 9.1.0** is the best-known JVM library for background jobs that has a MongoDB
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
| Enqueue one job | 1.11 ms | 1.40 ms | 1.26 ms |
| Enqueue 100 jobs | 2.05 ms | 3.53 ms | 3.18 ms |
| Enqueue a key that is already queued | 0.15 ms | 1.55 ms | 0.16 ms |
| Enqueue with one insert in a transaction | 1.28 ms | 2.03 ms | — |

<!-- /report -->

Memory allocated in the JVM:

<!-- report:enqueue-memory -->

| Operation | Plain driver | **errand4s** | JobRunr |
| --- | ---: | ---: | ---: |
| Enqueue one job | 20.3 KB | 74.2 KB | 30.0 KB |
| Enqueue 100 jobs | 0.39 MB | 2.25 MB | 1.30 MB |
| Enqueue a key that is already queued | 27.1 KB | 76.7 KB | 48.5 KB |
| Enqueue with one insert in a transaction | 52.6 KB | 126 KB | — |

<!-- /report -->

One job costs errand4s 0.3 ms more than a bare insert and 0.15 ms more than JobRunr. Its enqueue is one upsert that
also decides whether the job is new, which the server takes 0.3 ms longer to do than an insert. A key that is already
queued costs as much as a new job, because errand4s counts the repeat on the waiting job, and that is a write; the
plain loop and JobRunr write nothing then and answer in 0.15 and 0.16 ms. A hundred jobs take 3.5 ms with
`enqueueAll`, 10% more than JobRunr and 1.5 ms more than a bare `insertMany`: one more round trip for the server's time,
and documents with more fields. Before `enqueueAll`, in errand4s 0.2.1, they were a hundred round trips and took
132 ms.

### Running jobs

1,000 jobs wait in the queue, and a worker with 1 or with 8 slots runs them. A slot is a handler that can run at the
same time as the others: `concurrent` in errand4s, a worker in JobRunr, a thread in the plain loop. The clock starts
when the first handler starts and stops when the store reports all 1,000 jobs done, so the start of the worker and its
first poll are left out. [The next table](#from-an-enqueue-to-the-handler) measures that wait.

<!-- report:drain -->

| Queue | 1 slot | Runs per second | 8 slots | Runs per second |
| --- | ---: | ---: | ---: | ---: |
| Plain driver | 2.54 s | 393 | 0.49 s | 2,037 |
| **errand4s** | 3.48 s | 287 | 1.76 s | 567 |
| JobRunr | 3.49 s | 286 | 1.13 s | 882 |

<!-- /report -->

With one slot errand4s and JobRunr both run 287 jobs a second, and the plain loop 393. errand4s sends the same two
requests for every job as the plain loop, a claim and an outcome; the rest of the difference is that both of them do
more, and that the Runner notices a free slot up to a millisecond late. With 8 slots the plain loop is 3.6 times as
fast as errand4s and JobRunr 1.6 times. A Runner claims its jobs one after another from one loop, so its claims queue
behind each other, where the plain loop has eight threads that each claim on their own.

### From an enqueue to the handler

A worker with one slot waits with nothing to do. The benchmark waits a random time up to one poll interval, so that
the enqueue does not always arrive at the same moment of the worker's cycle, then enqueues one job and stops the clock
when the handler starts. Each line is 90 such jobs.

* **Enqueued in the same process.** `enqueueAuto` wakes the Runners that use the same store value in this process.
  A Runner with nothing running sleeps in steps of 50 ms and checks for a wake-up after each step.
* **Enqueued by another process.** Another store value, which is what a job from another service, or from another copy
  of this one, looks like. The Runner finds it at its next poll, after `pollEvery`, one second by default.
* **JobRunr** finds the job at its next poll, every 5 seconds here.

The plain loop has no number here: its wait is whatever interval its author chose.

<!-- report:pickup -->

| Queue | Mean | Median | 90th percentile | Slowest |
| --- | ---: | ---: | ---: | ---: |
| **errand4s**, enqueued in the same process | 36.5 ms | 38.2 ms | 58.8 ms | 74.0 ms |
| **errand4s**, enqueued by another process | 0.48 s | 0.47 s | 0.84 s | 1.01 s |
| JobRunr | 2.12 s | 1.88 s | 4.22 s | 4.94 s |

<!-- /report -->

In the same process the median wait is 38 ms and the slowest 74 ms: up to one 50 ms step, then the claim. From another
process it is 0.47 s, half of `pollEvery`, and never more than about one second. JobRunr's median is 1.9 s and its
slowest 4.9 s, which is its 5-second poll.

### What to take from it

* **errand4s is ahead of JobRunr on the wait before a job starts,** by a second or more. A Runner polls every second
  by default and is woken by an enqueue in the same process, where JobRunr polls MongoDB every 5 seconds at the
  shortest. It is even with JobRunr on one slot.
* **It is behind on 8 slots,** because one Runner claims one job at a time, and a little behind on enqueueing: 0.15 ms
  for one job and 0.3 ms for a hundred.
* **Most of the time is the database.** The plain loop, which does almost nothing else, takes 2.5 ms a job with one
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
| One errand | 3.98 s | 251 | 1.98 s | 506 |
| Beside an idle errand | 4.85 s | 206 | 2.32 s | 431 |

<!-- /report -->

Beside an idle errand the busy one runs about a fifth slower: 4.85 s instead of 3.98 s with 1 slot, and 2.32 s
instead of 1.98 s with 8. These are 5 samples from one JVM, which vary by up to a third, so read it as a fifth or a
little less. The first tip below avoids it.

## The in-memory store

`InMemoryErrands` from `errand4s-testkit` keeps the jobs in a map and follows the same rules as the MongoDB store. Its
numbers show how much of the time above is the database and how much is errand4s. Both on cats-effect.

<!-- report:stores -->

| Operation | MongoDB: time | MongoDB: memory | In memory: time | In memory: memory |
| --- | ---: | ---: | ---: | ---: |
| Enqueue one job | 1.40 ms | 74.2 KB | 28.4 µs | 9.42 KB |
| Enqueue 100 jobs | 3.53 ms | 2.25 MB | 197 µs | 838 KB |
| Enqueue a key that is already queued | 1.55 ms | 76.7 KB | 25.2 µs | 1.14 KB |
| Run 1,000 jobs, 1 slot | 3.48 s | — | 155 ms | — |
| Run 1,000 jobs, 8 slots | 1.76 s | — | 53.7 ms | — |

<!-- /report -->

With the in-memory store an enqueue takes 28 µs instead of 1.40 ms, and 1,000 jobs on one slot 0.16 s instead of
3.5 s. So about 98% of an enqueue and 96% of a run is the database.

The in-memory store is meant for tests. It finds a key or the next job by going through every run it holds, so it
slows down as runs pile up, and it is not measured in a transaction.

## Payload codecs

The payload codec writes the letter to BSON when it is enqueued and reads it back before the handler runs. There is
no server in this part. The letter is the one above: twelve fields, a recipient and three tags.

<!-- report:codecs -->

| Codec | Write: time | Write: memory | Read: time | Read: memory |
| --- | ---: | ---: | ---: | ---: |
| Hand-written code | 165 ns | 1.56 KB | 78.8 ns | 368 B |
| **WireCodec** | 337 ns | 2.16 KB | 398 ns | 1.47 KB |
| medeia | 544 ns | 4.90 KB | 218 ns | 1.89 KB |

<!-- /report -->

* **Hand-written code** builds the `BsonDocument` field by field. It is the practical limit.
* **`WireCodec`** is what `derives WireCodec` gives you, the default codec of errand4s.
* **medeia** is a BSON library that mongo4s turns into a `BsonDocumentCodec`.

`WireCodec` writes the letter in two thirds of medeia's time, and reads it in nearly twice medeia's time. The payload
is read from the run's document, which the driver has already parsed into a tree, and medeia works on that tree;
`WireCodec` is made for bytes and reads the tree through an adapter. Either way it is under half a microsecond, against 1.3 ms for an
enqueue.

## Choosing a runtime

The API is the same on all four, so this is a choice between effect systems and not between features. The same
operations as above, on MongoDB.

Time:

<!-- report:runtimes-time -->

| Operation | cats-effect | ZIO | rapid | Kyo |
| --- | ---: | ---: | ---: | ---: |
| Enqueue one job | 1.40 ms | 1.36 ms | 1.32 ms | 1.53 ms |
| Enqueue 100 jobs | 3.53 ms | 3.61 ms | 4.06 ms | 4.15 ms |
| Enqueue a key that is already queued | 1.55 ms | 1.58 ms | 1.51 ms | 2.33 ms |
| Enqueue with one insert in a transaction | 2.03 ms | 2.07 ms | 2.04 ms | 2.18 ms |

<!-- /report -->

Running 1,000 jobs:

<!-- report:runtimes-drain -->

| Runtime | 1 slot | Runs per second | 8 slots | Runs per second |
| --- | ---: | ---: | ---: | ---: |
| cats-effect | 3.48 s | 287 | 1.76 s | 567 |
| ZIO | 3.50 s | 285 | 2.00 s | 499 |
| rapid | 3.94 s | 254 | 1.93 s | 517 |
| Kyo | 4.28 s | 234 | 2.01 s | 498 |

<!-- /report -->

Memory allocated in the JVM:

<!-- report:runtimes-memory -->

| Operation | cats-effect | ZIO | rapid | Kyo |
| --- | ---: | ---: | ---: | ---: |
| Enqueue one job | 74.2 KB | 74.4 KB | 73.8 KB | 76.5 KB |
| Enqueue 100 jobs | 2.25 MB | 2.25 MB | 2.25 MB | 2.25 MB |
| Enqueue a key that is already queued | 76.7 KB | 76.9 KB | 76.3 KB | 78.7 KB |
| Enqueue with one insert in a transaction | 126 KB | 129 KB | 129 KB | 145 KB |

<!-- /report -->

* Enqueueing one job costs 1.32 to 1.40 ms on cats-effect, ZIO and rapid, and 1.53 ms on Kyo; a hundred jobs 3.5 to
  4.2 ms, with errors of up to a third on rapid and Kyo. In a transaction all four are within 7%.
* cats-effect and ZIO run 1,000 jobs on one slot in 3.5 s, rapid in 3.9 s and Kyo in 4.3 s; on 8 slots cats-effect is
  the fastest, at 1.76 s, and the other three take 1.9 to 2.0 s.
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

Measured with [JMH](https://github.com/openjdk/jmh) on December 18, 2026, on errand4s 0.2.1, except the enqueueing
without a transaction, which was measured again on December 19 on errand4s 0.3.0, the release that added
`enqueueAll`. The two runs are a day apart on the same machine, and the plain driver's single insert took 1.02 ms in
the first and 1.11 ms in the second, so compare numbers from different tables with that in mind. The code is in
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
* MongoDB and the JVM run in two containers that share a loopback interface, on separate CPU sets.

For enqueueing, JMH's 99.9% error is 6% of the score in the median, and up to a third for rapid and Kyo on a key that
is already queued and on a hundred jobs, which is why those numbers are out of line. The single-shot samples vary more: 6% in the median for running
1,000 jobs, about a fifth for the wait before the handler, and up to a third for two errands in one Runner. Read
smaller differences as none.

| | |
| --- | --- |
| Machine | Intel Core i7-13700KF, Ubuntu 24.04 in WSL 2 with 31 GB of memory |
| MongoDB | 8.2.12, a one-node replica set, 2 GB cache |
| JVM | Temurin 25.0.5.1, G1, a 1 GB heap |
| Libraries | mongo4s 7.1.0, Java driver 5.17.0, JobRunr 9.1.0, Jackson 2.23.1, medeia 1.0.10 |
| Runtimes | cats-effect 3.7.1, ZIO 2.1.27, rapid 2.10.0, Kyo 1.0.0-RC7 |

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
