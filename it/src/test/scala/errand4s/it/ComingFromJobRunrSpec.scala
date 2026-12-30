package errand4s.it

import java.nio.file.{Files, Path}

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

// format: off
object ComingFromJobRunrSpec:

  trait Mailer:
    def send(to: String, template: String, idempotencyKey: String): Unit

  object WithJobRunr:
    import java.time.{Instant, ZoneId}
    import java.time.temporal.ChronoUnit.HOURS

    import org.jobrunr.configuration.JobRunr
    import org.jobrunr.jobs.states.StateName
    import org.jobrunr.scheduling.JobRequestScheduler
    import org.jobrunr.server.JobActivator
    import org.jobrunr.server.runner.ThreadLocalJobContext
    import org.jobrunr.storage.StorageProvider
    import org.jobrunr.storage.Paging.AmountBasedList.ascOnUpdatedAt
    import org.jobrunr.jobs.lambdas.{JobRequest, JobRequestHandler}

    import scala.jdk.CollectionConverters.given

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

    final class SendDigest extends JobRequest:
      def getJobRequestHandler: Class[DigestHandler] = classOf[DigestHandler]

    final class DigestHandler(mailer: Mailer) extends JobRequestHandler[SendDigest]:
      def run(digest: SendDigest): Unit =
        mailer.send("team@example.com", "digest", ThreadLocalJobContext.getJobContext.getJobId.toString)

    def start(storage: StorageProvider, activator: JobActivator) =
      JobRunr
        .configure()
        .useJobActivator(activator)
        .useStorageProvider(storage)
        .useBackgroundJobServer(8)
        .initialize()
        .getJobRequestScheduler

    def enqueue(scheduler: JobRequestScheduler, letter: SendLetter) =
      scheduler.enqueue(letter)

      scheduler.schedule(
        Instant.now().plus(1, HOURS),
        letter,
      )

    def daily(scheduler: JobRequestScheduler) =
      scheduler.scheduleRecurrently(
        "digest",
        "0 9 * * *",
        ZoneId.of("Asia/Qyzylorda"),
        SendDigest(),
      )

    def again(storage: StorageProvider) =
      storage
        .getJobList(StateName.FAILED, ascOnUpdatedAt(100))
        .asScala
        .map { job =>
          job.enqueue()
          storage.save(job)
        }
  end WithJobRunr

  object After:
    import java.time.ZoneId

    import scala.concurrent.duration.*

    import cats.effect.IO

    import mongo4s.MongoDatabase
    import mongo4s.cats.CatsStream
    import mongo4s.bson.direct.WireCodec

    import errand4s.*
    import errand4s.mongo.MongoErrands

    import mongo4s.cats.CatsInstances.given
    import errand4s.mongo.MongoInstances.given
    import errand4s.runtime.cats.CatsInstances.given

    type Store = MongoErrands[IO, CatsStream[IO]]

    final case class Letter(to: String, template: String)
        derives WireCodec

    val sendLetter = Errand[Letter]("send-letter")
      .retry(
        Backoff.exponential(3.seconds, factor = 3, jitter = 0.5),
        attempts = 11,
      )

    val digest = Errand[Unit]("digest")

    def start(database: MongoDatabase[IO, CatsStream[IO]], mailer: Mailer) =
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

    def enqueue(errands: Store, letter: Letter) =
      errands.enqueueAuto(sendLetter(letter)) *>
      errands.enqueueAuto(
        sendLetter(letter),
        after = 1.hour,
      )

    def daily(errands: Store) =
      errands.scheduleUnitAuto(
        digest,
        Cron("0 9 * * *", ZoneId.of("Asia/Qyzylorda")),
        id = Some(ScheduleId("digest")),
      )

    def again(errands: Store) =
      errands.retryAllDead("send-letter", limit = 100)
  end After

  object Snippets:
    import java.time.Instant

    import scala.concurrent.duration.*

    import cats.syntax.all.*
    import cats.effect.IO

    import org.jobrunr.jobs.Job
    import org.jobrunr.jobs.states.{ScheduledState, StateName}
    import org.jobrunr.scheduling.JobRequestScheduler
    import org.jobrunr.storage.StorageProvider
    import org.jobrunr.storage.Paging.AmountBasedList.ascOnUpdatedAt

    import errand4s.*

    import After.{Letter, Store, sendLetter}
    import WithJobRunr.SendLetter

    import errand4s.mongo.MongoInstances.given
    import errand4s.runtime.cats.CatsInstances.given

    import scala.jdk.CollectionConverters.given

    def left(storage: StorageProvider): IO[Long] =
      IO.blocking {
        val stats = storage.getJobStats
        stats.getAwaiting + stats.getScheduled + stats.getEnqueued + stats.getProcessing + stats.getFailed
      }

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

    def stopRecurring(id: String, scheduler: JobRequestScheduler, storage: StorageProvider): IO[Unit] =
      IO.blocking {
        scheduler.deleteRecurringJob(id)
        storage
          .getJobList(StateName.SCHEDULED, ascOnUpdatedAt(1000))
          .asScala
          .filter(_.getRecurringJobId.filter(_ == id).isPresent)
          .foreach(job => storage.deletePermanently(job.getId))
      }
  end Snippets

  private def lines(text: String): Vector[String] =
    text.linesIterator.map(_.trim).filter(_.nonEmpty).toVector

  private def read(file: String): String =
    val root = Iterator.iterate(Path.of("").toAbsolutePath)(_.getParent).find(folder => Files.isDirectory(folder.resolve("docs"))).get
    Files.readString(root.resolve(file)).replace("\r\n", "\n")

  private def guide: String = read("docs/coming-from-jobrunr.md")

  private def source: String = read("it/src/test/scala/errand4s/it/ComingFromJobRunrSpec.scala")

  private def compiled(name: String): Vector[String] =
    lines(source.substring(source.indexOf(s"  object $name:\n"), source.indexOf(s"  end $name\n")))

  def examples(label: String): Vector[String] =
    s"(?s)[ ]*```scala$label\n(.*?)\n[ ]*```".r.findAllMatchIn(guide).map(_.group(1)).toVector

  def missing(label: String, name: String): Vector[String] =
    val code = compiled(name)
    examples(label).flatMap(_.split("\n[ ]*\n")).filterNot(part => code.containsSlice(lines(part)))
// format: on

final class ComingFromJobRunrSpec extends AnyWordSpec, Matchers:
  import ComingFromJobRunrSpec.{examples, missing}

  "the guide's examples" should {

    "come in pairs" in {
      examples(" jobrunr") should not be empty
      examples(" errand4s") should have size examples(" jobrunr").size.toLong
    }

    "be the JobRunr code compiled here" in {
      missing(" jobrunr", "WithJobRunr") shouldBe empty
    }

    "be the errand4s code compiled here" in {
      missing(" errand4s", "After") shouldBe empty
    }

    "have every other Scala block compiled here too" in {
      examples("") should not be empty
      missing("", "Snippets") shouldBe empty
    }
  }
