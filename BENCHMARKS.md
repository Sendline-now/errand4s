# Benchmarks

[← back to the README](README.md)

What `errand4s` costs next to JobRunr and next to a queue written by hand on the plain MongoDB driver, what the
in-memory store and the payload codecs cost, and which runtime is the fastest. Every number here is the time or the
memory of **one operation, so lower is better**. The only exception is runs per second, where higher is better.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="benchmarks/charts/drain-dark.svg">
  <img src="benchmarks/charts/drain-light.svg" width="480" alt="Running 1,000 empty jobs on MongoDB with 1 and with 8 slots: a plain driver loop, errand4s and JobRunr">
</picture>

<!-- after the run: write the alt text above with the six times from the drain table -->

<!-- after the run: three or four bold bullets with the numbers that matter, for example:
* **Running 1,000 jobs with 8 slots takes N s with errand4s and N s with JobRunr.** The plain driver loop takes N s.
* **A job enqueued in the same process starts after N ms with errand4s, and after N s with JobRunr**, which looks for
  work every 5 seconds at most.
* **Enqueueing one job costs N ms**, N% more than a bare insert. JobRunr takes N ms.
* **errand4s is behind where …** (say honestly where it loses: most likely 100 jobs, which errand4s enqueues one
  call at a time and JobRunr in one batch, and two errands in one Runner)
-->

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
* **Enqueue 100 jobs.** errand4s has no batch call, so it enqueues them one after another. JobRunr saves them with one
  call to its store, and the plain loop sends one `insertMany`.
* **Enqueue a key that is already queued.** The same key, or the same id for JobRunr, while that job still waits.
  Nothing new may be written. errand4s answers `AlreadyQueued` from one upsert, the plain loop sends an upsert that a
  unique index guards, and JobRunr tries to save the job and skips it when the id exists.
* **Enqueue with one insert in a transaction.** The outbox: the application inserts a letter and enqueues the job that
  sends it in the same MongoDB transaction, so either both are written or neither. JobRunr cannot join the
  application's transaction, so it has no number here.

Time:

<!-- report:enqueue-time -->

<!-- /report -->

Memory allocated in the JVM:

<!-- report:enqueue-memory -->

<!-- /report -->

<!-- after the run: two or three sentences on the enqueue tables: how far errand4s is from the plain insert, how it
compares with JobRunr on one job, and that 100 jobs one call at a time lose to a batch -->

### Running jobs

1,000 jobs wait in the queue, and a worker with 1 or with 8 slots runs them. A slot is a handler that can run at the
same time as the others: `concurrent` in errand4s, a worker in JobRunr, a thread in the plain loop. The clock starts
when the first handler starts and stops when the store reports all 1,000 jobs done, so the start of the worker and its
first poll are left out. [The next table](#from-an-enqueue-to-the-handler) measures that wait.

<!-- report:drain -->

<!-- /report -->

<!-- after the run: say how errand4s compares with JobRunr and with the plain loop, with 1 slot and with 8 -->

With one slot errand4s sends six requests for every job. Before each claim the Runner polls: it asks the server for
its clock, looks for schedules that are due, asks for the clock again and asks which errands have work. Then it claims
the job and, after the handler, writes the outcome. The plain loop sends two: the claim and the update. The other four
are what lets errand4s use the server's clock, advance schedules on any copy and take the errands in turn.

### From an enqueue to the handler

A worker with one slot waits with nothing to do. The benchmark waits a random time up to one poll interval, so that
the enqueue does not always arrive at the same moment of the worker's cycle, then enqueues one job and stops the clock
when the handler starts. Each line is 90 such jobs.

* **Enqueued in the same process.** `enqueueAuto` wakes the Runners that use the same store value in this process.
  A Runner that waits sleeps in steps of 50 ms and checks for a wake-up after each step.
* **Enqueued by another process.** Another store value, which is what a job from another service, or from another copy
  of this one, looks like. The Runner finds it at its next poll, after `pollEvery`, one second by default.
* **JobRunr** finds the job at its next poll, every 5 seconds here.

The plain loop has no number here: its wait is whatever interval its author chose.

<!-- report:pickup -->

<!-- /report -->

<!-- after the run: say what the median and the slowest wait are for each line, and that the same-process wake-up is
bounded by the 50 ms step -->

### What to take from it

<!-- after the run: three to five bullets, each with numbers, for example:
* where errand4s is ahead of JobRunr and by how much;
* where it is behind, and why (requests per job, no batch enqueue);
* how much of a job's time is the database, from the plain loop's column;
* that the server is on the same machine, so a network adds the same round trip to every request, and errand4s sends
  more requests per job than the plain loop
-->

### Libraries that are not here

* **db-scheduler** works on relational databases through JDBC. It has no MongoDB store of its own.
* **Quartz** keeps its jobs in memory or through JDBC. MongoDB job stores for it are separate projects outside Quartz.
* **Spring Batch** runs batch jobs made of steps. It is not a queue of small jobs.
* **ShedLock** only makes sure that a scheduled task runs on one node at a time. It has no queue.
* **JobRunr Pro** is the paid edition of JobRunr. The free edition is measured.

We know of no maintained Scala library for jobs on MongoDB to compare with.

## Two errands in one Runner

One Runner can handle several errands, each with its own slots. When every slot of every errand is taken, the Runner
checks for a free slot after a short pause, without asking the database. When another errand still has a free slot,
it polls instead, finds nothing it can take, and sleeps `pollEvery` in steps of 50 ms. A handler that finishes wakes
it at the end of the current step, so a busy errand can wait up to 50 ms for each slot that becomes free.

This measures that wait: 1,000 jobs of one errand, as above, in a Runner that handles only that errand and in a Runner
that also handles a second errand with nothing to do. errand4s on cats-effect.

<!-- report:two-errands -->

<!-- /report -->

<!-- after the run: say how much slower the busy errand runs beside an idle one, with 1 slot and with 8, and point to
the first tip below -->

## The in-memory store

`InMemoryErrands` from `errand4s-testkit` keeps the jobs in a map and follows the same rules as the MongoDB store. Its
numbers show how much of the time above is the database and how much is errand4s. Both on cats-effect.

<!-- report:stores -->

<!-- /report -->

<!-- after the run: say what share of an enqueue and of a run is the database -->

The in-memory store is meant for tests. It finds a key or the next job by going through every run it holds, so it
slows down as runs pile up, and it is not measured in a transaction.

## Payload codecs

The payload codec writes the letter to BSON when it is enqueued and reads it back before the handler runs. There is
no server in this part. The letter is the one above: twelve fields, a recipient and three tags.

<!-- report:codecs -->

<!-- /report -->

* **Hand-written code** builds the `BsonDocument` field by field. It is the practical limit.
* **`WireCodec`** is what `derives WireCodec` gives you, the default codec of errand4s.
* **medeia** is a BSON library that mongo4s turns into a `BsonDocumentCodec`.

<!-- after the run: say how far apart the codecs are, and that a few microseconds are small next to an enqueue of
a fraction of a millisecond -->

## Choosing a runtime

The API is the same on all four, so this is a choice between effect systems and not between features. The same
operations as above, on MongoDB.

Time:

<!-- report:runtimes-time -->

<!-- /report -->

Running 1,000 jobs:

<!-- report:runtimes-drain -->

<!-- /report -->

Memory allocated in the JVM:

<!-- report:runtimes-memory -->

<!-- /report -->

<!-- after the run: two or three bullets: which runtime is fastest where, how large the differences are next to the
database, and that the application's own runtime is the right choice when they are small -->

## Getting the most out of errand4s

* **Give an errand that is often full its own Runner.** A Runner with two errands polls while one of them is full,
  and the full one waits up to 50 ms for each free slot; see [Two errands in one Runner](#two-errands-in-one-runner).
  Two Runners on the same store do not have this wait.
* **Wake the Runner after a transaction.** A job enqueued in a transaction waits for the next poll, because errand4s
  does not learn when the transaction commits. Call `LocalWakeup.signal(errands)` after `withTransaction` returns, as
  [Transactions](docs/transactions.md#side-effects-must-stay-outside) shows.
* **Shorten `pollEvery` only as far as you need.** A job from another process waits up to one `pollEvery`. An idle
  Runner sends four requests per poll, so every copy of a service that polls each 100 ms sends about forty requests a
  second to an empty queue.
* **Raise `concurrent` for short jobs.** One poll claims a job for every free slot, so more slots share the cost of a
  poll.

## How it was measured

<!-- after the run: the dates of the run -->

Measured with [JMH](https://github.com/openjdk/jmh). The code is in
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

<!-- after the run: say how large JMH's 99.9% error is for enqueueing, and how much the single-shot samples vary -->

| | |
| --- | --- |
| Machine | <!-- after the run: CPU, memory and system --> |
| MongoDB | <!-- after the run: the version from mongo.txt -->, a one-node replica set, 2 GB cache |
| JVM | <!-- after the run: the version from java.txt -->, G1, a 1 GB heap |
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
