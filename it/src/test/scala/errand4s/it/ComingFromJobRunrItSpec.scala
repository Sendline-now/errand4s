package errand4s.it

import java.util.UUID
import java.time.{Instant, ZoneId}
import java.time.Duration as JavaDuration
import java.util.concurrent.ConcurrentLinkedQueue

import scala.concurrent.duration.*

import cats.effect.IO
import cats.syntax.all.*
import org.bson.UuidRepresentation
import org.jobrunr.JobRunrException
import org.jobrunr.jobs.mappers.JobMapper
import com.mongodb.client.MongoClients
import org.scalatest.BeforeAndAfterAll
import cats.effect.unsafe.implicits.global
import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers
import org.jobrunr.scheduling.cron.CronExpression
import org.jobrunr.jobs.{Job, JobDetails, JobParameter}
import com.mongodb.{ConnectionString, MongoClientSettings}
import org.jobrunr.jobs.states.{ScheduledState, StateName}
import org.jobrunr.utils.mapper.jackson.JacksonJsonMapper
import org.jobrunr.scheduling.{JobRequestScheduler, JobScheduler}
import org.jobrunr.storage.nosql.mongo.MongoDBStorageProvider
import org.jobrunr.server.{BackgroundJobServer, BackgroundJobServerConfiguration, JobActivator}

import mongo4s.{MongoClient, MongoDatabase}
import mongo4s.cats.{CatsStream, MongoClientResource}

import errand4s.*
import errand4s.mongo.MongoErrands
import errand4s.it.ComingFromJobRunrSpec.{After, Mailer, Snippets, WithJobRunr}

import mongo4s.cats.CatsInstances.given
import errand4s.mongo.MongoInstances.given
import errand4s.runtime.cats.CatsInstances.given

import scala.jdk.CollectionConverters.given

object ComingFromJobRunrItSpec:
  final case class Sent(to: String, id: String, at: Instant)

  final class Outbox(behave: () => Unit = () => ()) extends Mailer:
    private val sent = ConcurrentLinkedQueue[Sent]()

    def send(to: String, template: String, idempotencyKey: String): Unit =
      sent.add(Sent(to, idempotencyKey, Instant.now())): Unit
      behave()

    def all: List[Sent] = sent.asScala.toList

  final class Handlers(mailer: Mailer) extends JobActivator:
    def activateJob[T](kind: Class[T]): T =
      if kind == classOf[WithJobRunr.LetterHandler]
      then kind.cast(WithJobRunr.LetterHandler(mailer))
      else kind.cast(WithJobRunr.DigestHandler(mailer))
end ComingFromJobRunrItSpec

final class ComingFromJobRunrItSpec extends AnyWordSpec, Matchers, BeforeAndAfterAll:
  import ComingFromJobRunrItSpec.*

  private lazy val sync = MongoClients.create(
    MongoClientSettings
      .builder()
      .applyConnectionString(ConnectionString(MongoServer.replicaSet))
      .uuidRepresentation(UuidRepresentation.STANDARD)
      .build()
  )

  override def afterAll(): Unit = sync.close()

  private def newName(): String = s"coming_from_jobrunr_${UUID.randomUUID().toString.take(8)}"

  final private class Old(databaseName: String, behave: () => Unit):
    val outbox  = Outbox(behave)
    val storage = MongoDBStorageProvider(sync, databaseName)
    storage.setJobMapper(JobMapper(JacksonJsonMapper()))

    val scheduler = JobRequestScheduler(storage)

    def server(stopAfter: FiniteDuration = 10.seconds): BackgroundJobServer =
      val configuration = BackgroundJobServerConfiguration
        .usingStandardBackgroundJobServerConfiguration()
        .andWorkerCount(8)
        .andPollInterval(JavaDuration.ofSeconds(5))
        .andInterruptJobsAwaitDurationOnStopBackgroundJobServer(JavaDuration.ofMillis(stopAfter.toMillis))
      BackgroundJobServer(storage, JacksonJsonMapper(), Handlers(outbox), configuration)

    def running[A](body: => A): A =
      val started = server()
      started.start()
      try body
      finally started.stop()

    def enqueue(to: String): UUID = scheduler.enqueue(WithJobRunr.SendLetter(to, "welcome")).asUUID()

    def job(id: UUID): Job = storage.getJobById(id)

    def states(id: UUID): List[StateName] = job(id).getJobStates.asScala.map(_.getName).toList
  end Old

  private def old(behave: () => Unit = () => ()): Old = Old(newName(), behave)

  private def withStore[A](body: (MongoClient[IO, CatsStream[IO]], MongoDatabase[IO, CatsStream[IO]], After.Store) => IO[A]): A =
    MongoClientResource
      .fromConnectionString[IO](MongoServer.replicaSet)
      .use { client =>
        client.getDatabase(newName()).flatMap { database =>
          MongoErrands.create[IO, CatsStream[IO]](database).flatMap(errands => body(client, database, errands))
        }
      }
      .unsafeRunSync()

  private def eventually(limit: FiniteDuration)(condition: => Boolean): Boolean =
    val deadline = limit.fromNow
    while !condition && deadline.hasTimeLeft() do Thread.sleep(50)
    condition

  private def letter(to: String): Submission[After.Letter] = After.sendLetter(After.Letter(to, "welcome"))

  "the side-by-side programs" should {
    "send the letter that is due and keep the one for later" in {
      val before    = old()
      val scheduler = WithJobRunr.start(before.storage, Handlers(before.outbox))
      try
        WithJobRunr.enqueue(scheduler, WithJobRunr.SendLetter("alice@example.com", "welcome")): Unit
        eventually(40.seconds)(before.storage.countJobs(StateName.SUCCEEDED) == 1) shouldBe true
        before.outbox.all.map(sent => (sent.to, before.job(UUID.fromString(sent.id)).getState)) shouldBe List(("alice@example.com", StateName.SUCCEEDED))
        before.storage.countJobs(StateName.SCHEDULED) shouldBe 1
      finally scheduler.shutdown()

      val after           = Outbox()
      val (done, waiting) = withStore { (_, database, errands) =>
        for
          worker  <- After.start(database, after).start
          _       <- After.enqueue(errands, After.Letter("alice@example.com", "welcome"))
          _       <- IO.blocking(eventually(20.seconds)(after.all.nonEmpty))
          _       <- IO.sleep(500.millis)
          done    <- errands.inspect(RunId(after.all.head.id))
          waiting <- errands.pending(Set("send-letter"), 10)
          _       <- worker.cancel
        yield (done, waiting)
      }
      after.all.map(_.to) shouldBe List("alice@example.com")
      done.map(_.state) shouldBe Some(RunState.Done)
      waiting should have size 1
    }

    "agree on the time of the next digest" in {
      val before = old()
      WithJobRunr.daily(before.scheduler) shouldBe "digest"
      val next   = before.storage.getRecurringJobs.asScala.head.getNextRun
      val info   = withStore((_, _, errands) => After.daily(errands) *> errands.schedules(Set.empty, 10))
      info.map(schedule => (schedule.id.value, schedule.nextAt)) shouldBe List(("digest", next))
    }

    "put failed work back in the queue" in {
      val before = old()
      val id     = before.enqueue("bob@example.com")
      val job    = before.job(id)
      job.failed("no", JobRunrException("no", true)): Unit
      before.storage.save(job): Unit
      before.job(id).getState shouldBe StateName.FAILED
      WithJobRunr.again(before.storage) should have size 1
      before.job(id).getState shouldBe StateName.ENQUEUED

      val (dead, count, waiting) = withStore { (_, _, errands) =>
        for
          queued  <- errands.enqueueAuto(letter("bob@example.com"))
          _       <- Runner(errands).handle(After.sendLetter)(_ => IO.raiseError(Permanent("no"))).runDue
          dead    <- errands.inspect(queued.id)
          count   <- After.again(errands)
          waiting <- errands.inspect(queued.id)
        yield (dead.map(_.state), count, waiting.map(_.state))
      }
      (dead, count, waiting) shouldBe (Some(RunState.Dead), 1, Some(RunState.Pending))
    }
  }

  "the jobs that are already queued" should {
    "live next to errand4s in one database" in {
      val names = withStore { (_, database, errands) =>
        for
          _     <- IO.blocking(Old(database.name, () => ()).enqueue("alice@example.com"))
          _     <- errands.enqueueAuto(letter("alice@example.com"))
          names <- IO.blocking(sync.getDatabase(database.name).listCollectionNames().asScala.toSet)
        yield names
      }
      names should contain allOf ("jobs", "recurring_jobs", "background_job_servers", "metadata", "migrations", "errand_runs")
    }

    "move with their id, payload and time when they are due later" in {
      val before = old()
      val id     = UUID.randomUUID()
      val due    = Instant.now().plusSeconds(3600)
      before.scheduler.schedule(id, due, WithJobRunr.SendLetter("carol@example.com", "welcome")): Unit
      before.scheduler.schedule(Instant.now().plusSeconds(20), WithJobRunr.SendLetter("soon@example.com", "welcome")): Unit
      before.scheduler.schedule(due, WithJobRunr.SendDigest()): Unit

      val (moved, again, runs, left) = withStore { (_, _, errands) =>
        for
          moved <- Snippets.moveScheduled(before.storage, errands)
          again <- Snippets.moveScheduled(before.storage, errands)
          runs  <- errands.pending(Set.empty, 10)
          left  <- Snippets.left(before.storage)
        yield (moved, again, runs, left)
      }
      (moved, again, left) shouldBe (1, 0, 2L)
      runs.map(_.id.value) shouldBe List(id.toString)
      runs.head.payload.asDocument().getString("to").getValue shouldBe "carol@example.com"
      runs.head.runAt.toEpochMilli shouldBe due.toEpochMilli +- 2000L
    }

    "be queued once when a move is repeated" in {
      val before = old()
      val id     = UUID.randomUUID()
      val due    = Instant.now().plusSeconds(3600)
      val again  = IO.blocking(before.scheduler.schedule(id, due, WithJobRunr.SendLetter("carol@example.com", "welcome")))
      withStore { (_, _, errands) =>
        for
          _    <- again
          _    <- Snippets.moveScheduled(before.storage, errands)
          _    <- again
          _    <- Snippets.moveScheduled(before.storage, errands)
          runs <- errands.pending(Set.empty, 10)
          left <- Snippets.left(before.storage)
        yield (runs.size, left)
      } shouldBe (1, 0L)
    }

    "still hold the next occurrence after the recurring job is deleted" in {
      val before = old()
      WithJobRunr.daily(before.scheduler): Unit
      before.running {
        eventually(20.seconds)(before.storage.countJobs(StateName.SCHEDULED) == 1) shouldBe true
      }
      before.scheduler.deleteRecurringJob("digest")
      before.storage.getJobStats.getRecurringJobs shouldBe 0
      before.storage.countJobs(StateName.SCHEDULED) shouldBe 1
      Snippets.stopRecurring("digest", before.scheduler, before.storage).unsafeRunSync()
      before.storage.countJobs(StateName.SCHEDULED) shouldBe 0
    }

    "run that occurrence although the recurring job is deleted" in {
      val before = old()
      before.scheduler.scheduleRecurrently("often", JavaDuration.ofSeconds(30), WithJobRunr.SendDigest()): Unit
      before.running {
        eventually(20.seconds)(before.storage.countJobs(StateName.SCHEDULED) == 1) shouldBe true
        before.scheduler.deleteRecurringJob("often")
        eventually(50.seconds)(before.outbox.all.nonEmpty) shouldBe true
      }
    }

    "fail without a retry when their class is gone" in {
      val before = old()
      val id     = before.storage.save(Job(JobDetails("com.example.Gone", null, "run", List.empty[JobParameter].asJava))).getId
      before.running {
        eventually(20.seconds)(before.job(id).getState == StateName.FAILED) shouldBe true
        Thread.sleep(500)
      }
      before.states(id) shouldBe List(StateName.ENQUEUED, StateName.PROCESSING, StateName.FAILED)
    }

    "carry a name made by the compiler when they were Scala lambdas" in {
      val before = old()
      val id     = JobScheduler(before.storage).enqueue(() => println("hello")).asUUID()
      before.job(id).getJobDetails.getMethodName should include("$anonfun")
    }
  }

  "the differences" should {
    "include the retries, which the backoff in the guide repeats" in {
      val before = old(() => throw RuntimeException("no"))
      val id     = before.enqueue("alice@example.com")
      val state  = before.running {
        def retries = before.job(id).getJobStates.asScala.collect { case state: ScheduledState => state }
        eventually(20.seconds)(retries.nonEmpty) shouldBe true
        retries.head
      }
      state.getReason shouldBe "Retry 1 of 10"
      JavaDuration.between(state.getCreatedAt, state.getScheduledAt).toMillis shouldBe 3000L +- 200L

      val delays = (1 to 10).map(attempt => After.sendLetter.retryPolicy.backoff.delayFor(attempt, 0))
      delays shouldBe (1 to 10).map(attempt => math.pow(3, attempt).toLong.seconds)
      delays.reduce(_ + _).toHours shouldBe 24L
      After.sendLetter.attempts shouldBe 11
      Retry.default.attempts shouldBe 5
      (1 to 4).map(attempt => Retry.default.backoff.delayFor(attempt, 0)).reduce(_ + _) shouldBe 450.seconds
    }

    "include a stop, which costs JobRunr a retry and errand4s nothing" in {
      val before = old(() => Thread.sleep(20000))
      val id     = before.enqueue("alice@example.com")
      val server = before.server(stopAfter = 1.second)
      server.start()
      eventually(20.seconds)(before.outbox.all.nonEmpty) shouldBe true
      server.stop()
      eventually(5.seconds)(before.job(id).getState == StateName.SCHEDULED) shouldBe true
      before.job(id).getJobState[ScheduledState].getReason shouldBe "Retry 1 of 10"

      withStore { (_, _, errands) =>
        for
          queued  <- errands.enqueueAuto(letter("alice@example.com"))
          began   <- IO.deferred[Unit]
          worker  <- Runner(errands).handle(After.sendLetter)(_ => began.complete(()) *> IO.never).shutdownGrace(100.millis).run.start
          _       <- began.get
          _       <- worker.cancel
          stopped <- errands.inspect(queued.id)
        yield stopped.map(run => (run.state, run.attempts))
      } shouldBe Some((RunState.Pending, 0))
    }

    "include an occurrence that comes while the last one runs: skipped by JobRunr, queued by errand4s" in {
      val before = old(() => Thread.sleep(17000))
      before.scheduler.scheduleRecurrently("often", JavaDuration.ofSeconds(5), WithJobRunr.SendDigest()): Unit
      before.running(Thread.sleep(40000))
      val starts = before.outbox.all.map(_.at)
      starts.size should be >= 1
      starts.zip(starts.drop(1)).foreach((one, next) => JavaDuration.between(one, next).toSeconds should be >= 17L)

      val waiting = withStore { (_, _, errands) =>
        for
          _       <- errands.scheduleUnitAuto(After.digest, Every(1.second))
          worker  <- Runner(errands).handle(After.digest)(_ => IO.never).shutdownGrace(100.millis).run.start
          _       <- IO.sleep(6.seconds)
          waiting <- errands.pending(Set("digest"), 10)
          _       <- worker.cancel
        yield waiting.size
      }
      waiting should be >= 2
    }

    "include some cron rules" in {
      val zone = ZoneId.of("America/New_York")

      def next(expression: String, now: String): List[Instant] =
        val at = Instant.parse(now)
        CronExpression(expression).next(at, at, zone) :: Cron(expression, zone).nextAfter(at).toList

      next("0 9 * * MON-FRI", "2026-12-01T15:00:00Z") shouldBe List.fill(2)(Instant.parse("2026-12-02T14:00:00Z"))
      next("30 1 * * *", "2026-11-01T04:30:00Z") shouldBe List.fill(2)(Instant.parse("2026-11-01T05:30:00Z"))
      next("30 2 * * *", "2026-03-08T05:30:00Z") shouldBe List("2026-03-08T07:30:00Z", "2026-03-08T07:00:00Z").map(Instant.parse(_))
      next("0 9 */2 * MON", "2026-12-01T15:00:00Z") shouldBe List("2026-12-07T14:00:00Z", "2026-12-03T14:00:00Z").map(Instant.parse(_))

      List("0 0 9 * * *", "0 9 L * *", "0 9 * * 5L", "0 9 * January *").foreach { expression =>
        CronExpression(expression).next(Instant.now(), Instant.now(), zone).isAfter(Instant.now()) shouldBe true
        an[IllegalArgumentException] should be thrownBy Cron(expression, zone)
      }
    }

    "include a transaction that rolls back: the JobRunr job stays, the errand does not" in {
      val before  = old()
      val waiting = withStore { (client, _, errands) =>
        val both = client.withTransaction {
          IO.blocking(before.enqueue("alice@example.com")) *> errands.enqueue(letter("alice@example.com")) *> IO.raiseError[Unit](RuntimeException("no"))
        }
        both.attempt *> errands.pending(Set.empty, 10)
      }
      waiting shouldBe empty
      before.storage.countJobs(StateName.ENQUEUED) shouldBe 1
    }

    "not include a second enqueue with the same id, which adds nothing in either" in {
      val before = old()
      val id     = UUID.randomUUID()
      before.scheduler.enqueue(id, WithJobRunr.SendLetter("alice@example.com", "welcome")): Unit
      before.scheduler.enqueue(id, WithJobRunr.SendLetter("alice@example.com", "welcome")): Unit
      before.storage.countJobs(StateName.ENQUEUED) shouldBe 1

      withStore { (_, _, errands) =>
        val once = errands.enqueueAuto(letter("alice@example.com"), id = RunId(id.toString)).map(_.isNew)
        (once, once).tupled
      } shouldBe (true, false)
    }
  }
