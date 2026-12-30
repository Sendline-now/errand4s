# Coming from JobRunr

[← back to the README](../README.md) · [all guides](README.md)

Your handlers, your retries and your cron rules move with small changes. A job stops being a Java class name in the
database and becomes a name you choose with a typed payload. The part that needs care is the work JobRunr has already
stored: `errand4s` cannot read it, a failing job can stay there for a day, and a recurring job leaves one more run
behind when you delete it. Read [The jobs already queued](#the-jobs-already-queued) before you switch anything off.

Both libraries can run in one service, against one MongoDB. JobRunr keeps its collections in the database `jobrunr`
unless you gave it another one; `errand4s` uses `errand_runs` and `errand_schedules` in the database you pass. The names
do not collide even in one database. JobRunr uses the synchronous MongoDB driver and `errand4s` the reactive one, so the
service has two clients during the move.

This page was checked against `org.jobrunr:jobrunr` 9.1.1, the open-source edition, with its MongoDB storage.

* [Side by side](#side-by-side)
* [Before you start](#before-you-start)
* [One job at a time](#one-job-at-a-time)
* [The jobs already queued](#the-jobs-already-queued)
* [The calls](#the-calls)
* [What behaves differently](#what-behaves-differently)
* [Tests](#tests)

## Side by side

The same small program in both libraries: it sends letters now and later, and a digest every morning. The JobRunr side
uses `JobRequest`, which fits Scala better than a lambda.

### A job and its handler

<table>
<tr><th width="50%">JobRunr</th><th width="50%">errand4s</th></tr>
<tr><td valign="top">

```scala jobrunr
final class SendLetter(
    val to: String,
    val template: String,
) extends JobRequest:
  def this() = this("", "")

  def getJobRequestHandler: Class[LetterHandler] =
    classOf[LetterHandler]

final class LetterHandler(mailer: Mailer)
    extends JobRequestHandler[SendLetter]:

  def run(letter: SendLetter): Unit =
    val id = ThreadLocalJobContext.getJobContext.getJobId
    mailer.send(letter.to, letter.template, id.toString)
```

</td><td valign="top">

```scala errand4s
final case class Letter(to: String, template: String)
    derives WireCodec

val sendLetter = Errand[Letter]("send-letter")
  .retry(
    Backoff.exponential(3.seconds, factor = 3, jitter = 0.5),
    attempts = 11,
  )
```

</td></tr>
</table>

The backoff repeats JobRunr's defaults: ten retries after 3, 9, 27 seconds and so on. `jitter = 0.5` spreads them.

### Running the workers

<table>
<tr><th width="50%">JobRunr</th><th width="50%">errand4s</th></tr>
<tr><td valign="top">

```scala jobrunr
JobRunr
  .configure()
  .useJobActivator(activator)
  .useStorageProvider(storage)
  .useBackgroundJobServer(8)
  .initialize()
  .getJobRequestScheduler
```

</td><td valign="top">

```scala errand4s
MongoErrands
  .create[IO, CatsStream[IO]](database)
  .flatMap { errands =>
    Runner(errands)
      .handle(sendLetter, concurrent = 8) { run =>
        val Letter(to, template) = run.payload
        IO.blocking(
          mailer.send(to, template, run.id.value)
        )
      }
      .run
  }
```

</td></tr>
</table>

### Enqueue now and later

<table>
<tr><th width="50%">JobRunr</th><th width="50%">errand4s</th></tr>
<tr><td valign="top">

```scala jobrunr
scheduler.enqueue(letter)

scheduler.schedule(
  Instant.now().plus(1, HOURS),
  letter,
)
```

</td><td valign="top">

```scala errand4s
errands.enqueueAuto(sendLetter(letter)) *>
errands.enqueueAuto(
  sendLetter(letter),
  after = 1.hour,
)
```

</td></tr>
</table>

### A recurring job

<table>
<tr><th width="50%">JobRunr</th><th width="50%">errand4s</th></tr>
<tr><td valign="top">

```scala jobrunr
scheduler.scheduleRecurrently(
  "digest",
  "0 9 * * *",
  ZoneId.of("Asia/Qyzylorda"),
  SendDigest(),
)
```

</td><td valign="top">

```scala errand4s
errands.scheduleUnitAuto(
  digest,
  Cron("0 9 * * *", ZoneId.of("Asia/Qyzylorda")),
  id = Some(ScheduleId("digest")),
)
```

</td></tr>
</table>

The programs with their imports are in
[`ComingFromJobRunrSpec`](../it/src/test/scala/errand4s/it/ComingFromJobRunrSpec.scala).

## Before you start

Stay with JobRunr if one of these is a requirement:

* **The dashboard.** JobRunr has a web UI with every job, its history and buttons to requeue and delete. `errand4s` has
  none. It has [operator calls](operations.md), metrics and a [Grafana
  dashboard](observability.md#the-dashboard-and-max-vs-sum).
* **A store other than MongoDB.** JobRunr also supports SQL databases.
* **Java code, or Scala 2.** `errand4s` needs Scala 3.9 and JDK 17.
* **Progress, logs and steps inside a job.** `JobContext` writes progress bars and log lines to the dashboard, keeps
  metadata, and `runStepOnce` skips a finished step on a retry. A handler here gets the payload, the id and the attempt.
* **JobRunr Pro features**, such as priority queues. `errand4s` has no priorities, batches or workflows.

Server tags have no counterpart by name. A Runner takes only the errands it has a handler for, so a service that
registers one handler does the work of a tagged server.

## One job at a time

1. Add `errand4s-cats` or another runtime, `errand4s-mongo4s` and the mongo4s client. Create the store next to JobRunr.
2. Give each kind of job an `Errand` with a name that will not change, and write its payload as a case class. Do not
   reuse the class name: the point of the name is that you can rename the class.
3. Move the handler. If it blocks, wrap it in `IO.interruptible`, or in `IO.blocking` when it must not be interrupted.
   JobRunr always interrupts the thread. Set `concurrent`: it is **1** for each errand until you say otherwise.
4. Deploy the handlers of both libraries everywhere, with the old code still enqueueing. A copy that does not know an
   errand leaves it alone, so the order of the rollout does not matter.
5. Switch the enqueue calls of one kind of job, and look at `errands.statsByKind`. Go on with the next kind.
6. Switch the [recurring jobs](#recurring-jobs) one by one.
7. Drain JobRunr, as described below, and remove it.

## The jobs already queued

JobRunr stores a job as JSON text in the field `jobAsJson` of the collection `jobs`. It holds the class of the handler,
the method and the class of each argument. Two things follow:

* **Keep the old classes, under their old names, until the queue is empty.** When the class is gone, the job
  goes to `FAILED` without a retry.
* **A Scala lambda is stored under a name the compiler made**, such as `f$proxy1$1$$anonfun$1`. A new build can make
  another name. If you enqueue lambdas, drain those jobs with the build that wrote them.

### How long draining takes

With the old enqueue calls gone, leave the JobRunr workers on and wait. A job that keeps failing takes ten retries, the
last one after 16 hours, so it needs **24.6 hours** in total before it is `FAILED`. Jobs scheduled for next month
need until next month, unless you move them.

This counts what is left, in `mongosh`:

```javascript
db.getSiblingDB("jobrunr").jobs.aggregate([{ $group: { _id: "$state", jobs: { $sum: 1 } } }])
db.getSiblingDB("jobrunr").recurring_jobs.countDocuments()
```

JobRunr is done when `AWAITING`, `SCHEDULED`, `ENQUEUED` and `PROCESSING` are at zero and there are no recurring jobs.
`SUCCEEDED` and `DELETED` are history: JobRunr removes a succeeded job after 36 hours and 72 more. `FAILED` jobs stay
until you requeue or delete them, so go through them before you drop the database.

### Move the scheduled jobs

Jobs due later can move with their id and time:

```scala
def moveScheduled(storage: StorageProvider, errands: Store): IO[Int] =
  for
    now  <- IO.realTimeInstant
    jobs <- IO.blocking(storage.getJobList(StateName.SCHEDULED, ascOnUpdatedAt(1000)).asScala.toList)
    later = jobs.filter(job => job.getRecurringJobId.isEmpty && dueAt(job).isAfter(now.plusSeconds(60)))
    moved <- later.traverse(job => move(job, now, storage, errands))
  yield moved.count(identity)

def move(job: Job, now: Instant, storage: StorageProvider, errands: Store): IO[Boolean] =
  job.getJobDetails.getJobParameterValues.toList match
    case List(old: SendLetter) =>
      val after = (dueAt(job).toEpochMilli - now.toEpochMilli).millis
      errands.enqueueAuto(sendLetter(Letter(old.to, old.template)), after, id = Some(RunId(job.getId.toString))) *>
        IO.blocking(storage.deletePermanently(job.getId)).as(true)
    case _                     => IO.pure(false)

def dueAt(job: Job): Instant = job.getJobState[ScheduledState].getScheduledAt
```

* The id makes a second run of the move safe. If the process stops between the two writes, the next call finds the
  errand already queued and only deletes the old job.
* Jobs due within a minute stay with JobRunr. Its server picks up a scheduled job one poll interval ahead, 15 seconds by
  default. If you raised the interval, raise the minute too.
* A job that waits for its next retry is also `SCHEDULED`. It moves and starts again at attempt 1.
* One call looks at 1,000 jobs. Repeat it until it returns 0, and add a `case` for each request class you have.

### Recurring jobs

JobRunr writes the next run of a recurring job as a `SCHEDULED` job ahead of time. `deleteRecurringJob` removes the rule
and leaves that job, so the digest would be sent once more by JobRunr and once by `errand4s`. Remove both:

```scala
def stopRecurring(id: String, scheduler: JobRequestScheduler, storage: StorageProvider): IO[Unit] =
  IO.blocking {
    scheduler.deleteRecurringJob(id)
    storage
      .getJobList(StateName.SCHEDULED, ascOnUpdatedAt(1000))
      .asScala
      .filter(_.getRecurringJobId.filter(_ == id).isPresent)
      .foreach(job => storage.deletePermanently(job.getId))
  }
```

Do it between two runs, in this order:

1. Deploy a version that no longer calls `scheduleRecurrently` for this job. An old copy that restarts would register
   the rule again, so wait until the last one is gone.
2. Call `stopRecurring`. Call it again after one poll interval, in case a server was in the middle of writing the next
   run.
3. Register the schedule with `scheduleUnitAuto` or `scheduleAuto`. A new schedule starts from now and does not make up
   for earlier runs.

If a run in between would be missed, enqueue it by hand. If the handler can recognize a second digest for the same
day, the order matters less.

## The calls

| JobRunr | `errand4s` |
| --- | --- |
| `enqueue(request)`, `enqueue(id, request)` | `enqueueAuto(errand(payload))`, with `id = RunId(...)` |
| `enqueue(stream)` | `enqueueAllAuto(submissions)` |
| `schedule(instant, request)` | `enqueueAuto(submission, after = duration)`; there is no variant with an instant |
| `scheduleRecurrently(id, cron, zone, request)` | `scheduleAuto(submission, Cron(cron, zone), id = Some(ScheduleId(id)))` |
| `scheduleRecurrently(id, duration, request)` | `scheduleAuto(submission, Every(interval), id = ...)` |
| `deleteRecurringJob(id)` | `unscheduleAuto(ScheduleId(id))` |
| `delete(id)` | `cancel(RunId(id))` |
| requeue in the dashboard, or `job.enqueue()` and `storage.save(job)` | `retryDead(id)`, `retryAllDead(name)` |
| `storage.getJobById(id)`, `getJobStats` | `inspect(id)`, `stats`, `statsByKind` |
| `@Job(retries = 3)` | `.retry(backoff, attempts = 4)`, which counts the first run too |
| `RetryFilter(retries, seed)` | `Backoff.exponential` or `Backoff.fixed`, for each errand |
| `JobRunrException(message, true)` to stop retrying | `Permanent(cause)` |
| `JobFilter`, `useMetrics` | `runner.observe`, `errand4s-metrics4s`, `errand4s-logging4s` |
| `useBackgroundJobServer(workers)` | `concurrent` on each `handle` |
| `andPollInterval` | `runner.pollEvery` |
| `andDeleteSucceededJobsAfter` | `retention` of the store, or `errand.withRetention` |

## What behaves differently

**Retries and failures**

* **The default gives up sooner.** JobRunr makes 11 attempts over a day. `Errand` without `.retry` makes 5 within about
  eight minutes. Set the policy for work that waits for a third party to recover.
* **Attempts count when a run starts.** If the process is killed, JobRunr finds the job after four poll intervals, 60
  seconds by default, and records a failure. Here the lease ends after 30 seconds, another Runner takes the run, and the
  attempt stays spent. Both can run a job twice, so keep using the id as the idempotency key.
* **A stop costs no attempt.** JobRunr waits up to 10 seconds, interrupts the job and records a failed attempt. A Runner
  waits 30 seconds, then returns the run with its attempt given back.
* **An unreadable payload is dead at once.** There are no retries for it. Use a new name, such as `send-letter.v2`, when
  a payload changes in a way the old codec cannot read.

**Workers**

* **Concurrency is for each errand, not for the server.** JobRunr shares one pool, 8 workers for each CPU, or 16 on Java
  21 and later. Here each errand has its own slots, 1 by default, so a slow kind cannot take the slots of another.
* **Polling is every second, not every 15.** An `enqueueAuto` in the same process as the Runner starts at once. Each
  copy sends more queries when it is idle; raise `pollEvery` if that matters.

**Recurring jobs**

* **Overlapping runs are queued.** JobRunr skips an occurrence while the last run of the same recurring job is queued or
  running. Here each occurrence is a run of its own. With `concurrent = 1` and one copy they wait in line; with more
  copies they can overlap. Give a job enough time, or let the handler check.
* **Cron has five fields.** No seconds, no `L`, and month and day names only with three letters. `Cron` throws when it
  is created. For a job every few seconds use `Every`.
* **Day of month together with day of week.** For `0 9 */2 * MON` JobRunr runs on Mondays with an odd date. Here only a
  plain `*` counts as "any", so it runs on every odd date and on every Monday.
* **The hour that does not exist.** When clocks go from 02:00 to 03:00, `30 2 * * *` runs at 03:30 in JobRunr and at
  03:00 here.
* **The zone is required.** JobRunr takes the zone of the JVM when you leave it out. Find out which one that was.

**Transactions**

* A JobRunr job is written outside the MongoDB transaction of the application. If the transaction rolls back, the job
  stays. `errands.enqueue` inside `client.withTransaction` commits or rolls back with your data, see
  [Transactions](transactions.md). If you enqueued after the commit to get around this, you can move the call inside.

## Tests

* Instead of `InMemoryStorageProvider` take `InMemoryErrands` from `errand4s-testkit`. It comes with a clock you move by
  hand, so a test of a retry does not wait. `runner.runDue` handles what is due and returns.
* Keep one test with a real MongoDB for the transaction. See [Testing](testing.md).
