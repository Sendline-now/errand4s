package errand4s.testkit

import java.time.{Instant, ZoneId}
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.testing.scalatest.AsyncIOSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AsyncWordSpec

import errand4s.*

import errand4s.testkit.InMemoryInstances.given
import errand4s.runtime.cats.CatsInstances.given

final class InMemoryErrandsSpec extends AsyncWordSpec, AsyncIOSpec, Matchers:

  private def fresh(initial: Instant = Instant.parse("2026-01-01T00:00:00Z")): (ManualClock, InMemoryErrands[IO, Any]) =
    val clock = ManualClock(initial)
    clock -> InMemoryErrands[IO, Any](clock)

  private val letter: Errand[String] =
    Errand[String]("send-letter").retry(Backoff.exponential(10.seconds), attempts = 3)

  "InMemoryErrands" should {
    "enqueue, take, finish and count the attempt at claim time" in {
      val (clock, errands) = fresh()
      for
        queued    <- errands.enqueueAuto(letter("hello"), after = 1.second)
        _          = queued.id.value should not be empty
        none      <- errands.take(10, Set("send-letter"), WorkerId("w1"), 30.seconds, includeExpired = false)
        _          = none shouldBe empty
        _         <- IO(clock.advance(1.second))
        taken     <- errands.take(10, Set("send-letter"), WorkerId("w1"), 30.seconds, includeExpired = false)
        _          = taken.map(_.payload) shouldBe List("hello")
        _          = taken.map(_.attempt) shouldBe List(1)
        _          = taken.map(_.leaseToken) shouldBe List(1L)
        _         <- errands.finish(taken.head)
        again     <- errands.take(10, Set("send-letter"), WorkerId("w1"), 30.seconds, includeExpired = false)
        _          = again shouldBe empty
        inspected <- errands.inspect(queued.id)
        _          = inspected.map(_.state) shouldBe Some(RunState.Done)
      yield succeed
    }

    "honour after, keys and the pending-only default scope" in {
      val (clock, errands) = fresh()
      for
        queued       <- errands.enqueueAuto(letter("first"), after = 1.hour, key = "k")
        _             = queued shouldBe Enqueued.Queued(queued.id)
        early        <- errands.take(10, Set("send-letter"), WorkerId("w1"), 30.seconds, includeExpired = false)
        _             = early shouldBe empty
        duplicate    <- errands.enqueueAuto(letter("second"), key = Some("k"))
        _             = duplicate shouldBe Enqueued.AlreadyQueued(queued.id)
        _            <- IO(clock.advance(1.hour))
        taken        <- errands.take(10, Set("send-letter"), WorkerId("w1"), 30.seconds, includeExpired = false)
        _             = taken.map(_.id) shouldBe List(queued.id)
        whileRunning <- errands.enqueueAuto(letter("third"), key = "k")
        _             = whileRunning shouldBe Enqueued.Queued(whileRunning.id)
        _             = whileRunning.id should not be queued.id
        _            <- errands.finish(taken.head)
        afterFinish  <- errands.enqueueAuto(letter("fourth"), key = "k")
        _             = afterFinish shouldBe Enqueued.AlreadyQueued(whileRunning.id)
      yield succeed
    }

    "block running keys in the strict scope" in {
      val clock   = ManualClock()
      val errands = InMemoryErrands[IO, Any](clock, KeyScope.PendingAndRunning)
      for
        first     <- errands.enqueueAuto(letter("first"), key = "k")
        taken     <- errands.take(1, Set("send-letter"), WorkerId("w"), 30.seconds, includeExpired = false).map(_.head)
        duplicate <- errands.enqueueAuto(letter("second"), key = "k")
        _          = duplicate shouldBe Enqueued.AlreadyQueued(first.id, RunState.Running)
        _         <- errands.finish(taken)
        again     <- errands.enqueueAuto(letter("third"), key = "k")
        _          = again shouldBe Enqueued.Queued(again.id)
      yield succeed
    }

    "return an attempt on returnNow so a last-attempt job stays claimable" in {
      val (_, errands) = fresh()
      val once         = Errand[Unit]("one").retry(Backoff.fixed(1.second), attempts = 1)
      for
        _         <- errands.enqueueAuto(once(()))
        taken     <- errands.take(1, Set("one"), WorkerId("w"), 1.second, includeExpired = false).map(_.head)
        _          = taken.attempt shouldBe 1
        _         <- errands.returnNow(taken)
        again     <- errands.take(1, Set("one"), WorkerId("w"), 1.second, includeExpired = false)
        _          = again.map(_.attempt) shouldBe List(1)
        _          = again.map(_.leaseToken) shouldBe List(2L)
        inspected <- errands.inspect(again.head.id)
        _          = inspected.map(_.attempts) shouldBe Some(1)
      yield succeed
    }

    "accept finish with the current token after expiry if nobody reclaimed, and reject the old token after reclaim" in {
      val (clock, errands) = fresh()
      for
        first <- errands.enqueueAuto(letter("x"))
        claim <- errands.take(1, Set("send-letter"), WorkerId("w1"), 1.second, includeExpired = false).map(_.head)
        _     <- IO(clock.advance(2.seconds))
        _     <- errands.finish(claim)
        done  <- errands.inspect(first.id)
        _      = done.map(_.state) shouldBe Some(RunState.Done)

        second    <- errands.enqueueAuto(letter("y"))
        claim2    <- errands.take(1, Set("send-letter"), WorkerId("w1"), 1.second, includeExpired = false).map(_.head)
        _         <- IO(clock.advance(2.seconds))
        reclaimed <- errands.take(1, Set("send-letter"), WorkerId("w2"), 30.seconds, includeExpired = true)
        _          = reclaimed.map(_.leaseToken) shouldBe List(2L)
        _          = reclaimed.map(_.attempt) shouldBe List(2)
        late      <- errands.finish(claim2)
        _          = late shouldBe LeaseResult.Late
        _         <- errands.finish(reclaimed.head)
        finished  <- errands.inspect(second.id)
        _          = finished.map(_.state) shouldBe Some(RunState.Done)
      yield succeed
    }

    "roll back an enqueue in a failed in-memory transaction and commit a successful one" in {
      val (_, errands) = fresh()
      val boom         = new RuntimeException("boom")
      for
        _      <- errands.withTransaction {
                    errands.enqueue(letter("rolled-back"))
                  }
        ok     <- errands.take(10, Set("send-letter"), WorkerId("w"), 30.seconds, includeExpired = false)
        _       = ok.map(_.payload) shouldBe List("rolled-back")
        _      <- errands.finish(ok.head)
        failed <- errands.withTransaction {
                    errands.enqueue(letter("also-rolled-back")) *> IO.raiseError[Unit](boom)
                  }.attempt
        _       = failed.left.map(_.getMessage) shouldBe Left("boom")
        none   <- errands.take(10, Set("send-letter"), WorkerId("w"), 30.seconds, includeExpired = false)
        _       = none shouldBe empty
      yield succeed
    }

    "bury permanent failures immediately and count retryable failures in attempts" in {
      val (_, errands) = fresh()
      for
        id         <- errands.enqueueAuto(letter("x")).map(_.id)
        claim      <- errands.take(1, Set("send-letter"), WorkerId("w"), 30.seconds, includeExpired = false).map(_.head)
        _          <- errands.fail(claim, Failure(FailureKind.Permanent, "no point"), None)
        inspected  <- errands.inspect(id)
        _           = inspected.map(_.state) shouldBe Some(RunState.Dead)
        _           = inspected.map(_.attempts) shouldBe Some(1)
        dead       <- errands.deadLetters(None, 10, None)
        _           = dead.map(_.name) shouldBe List("send-letter")
        retried    <- errands.retryDead(id)
        _           = retried shouldBe Change.Requeued
        afterRetry <- errands.inspect(id)
        _           = afterRetry.map(_.attempts) shouldBe Some(0)
        _           = afterRetry.map(_.state) shouldBe Some(RunState.Pending)
        _          <- errands.cancel(id)
        cancelled  <- errands.inspect(id)
        _           = cancelled.map(_.state) shouldBe Some(RunState.Cancelled)
      yield succeed
    }

    "advance a schedule with deterministic ids, grace and missed policies" in {
      val start            = Instant.parse("2026-12-21T03:00:00Z") // Monday 08:00 in Asia/Qyzylorda
      val (clock, errands) = fresh(start)
      val digest           = Errand[Unit]("digest")
      for
        scheduleId <- errands.scheduleUnitAuto(digest, Cron("0 9 * * *", ZoneId.of("Asia/Qyzylorda")), missed = Missed.Skip, id = Some(ScheduleId("weekly")))
        _           = scheduleId shouldBe ScheduleId("weekly")
        _          <- IO(clock.set(Instant.parse("2026-12-21T04:00:30Z"))) // 09:00:30 local, inside the grace
        advanced   <- errands.advanceSchedules(Set("digest"), 1.minute)
        _           = advanced shouldBe 1
        occurrence <- errands.inspect(RunIds.occurrenceId(ScheduleId("weekly"), Instant.parse("2026-12-21T04:00:00Z")))
        _           = occurrence.map(_.state) shouldBe Some(RunState.Pending)
        _          <- errands.advanceSchedules(Set("digest"), 1.minute)
        _          <- IO(clock.set(Instant.parse("2026-12-23T10:00:00Z")))
        oldMissed  <- errands.advanceSchedules(Set("digest"), 1.minute)
        _           = oldMissed shouldBe 1
        nothing    <- errands.inspect(RunIds.occurrenceId(ScheduleId("weekly"), Instant.parse("2026-12-23T04:00:00Z")))
        _           = nothing shouldBe None
        _          <- errands.unscheduleAuto(ScheduleId("weekly"))
        gone       <- errands.advanceSchedules(Set("digest"), 1.minute)
        _           = gone shouldBe 0
      yield succeed
    }

    "compute cron DST gap and overlap vectors and Every elapsed time" in {
      val ny          = ZoneId.of("America/New_York")
      val gap         = Cron("30 2 * * *", ny)
      gap.nextAfter(Instant.EPOCH, Instant.parse("2026-03-08T00:00:00Z")) shouldBe Some(Instant.parse("2026-03-08T07:00:00Z"))
      val overlap     = Cron("30 1 * * *", ny)
      overlap.nextAfter(Instant.EPOCH, Instant.parse("2026-11-01T00:00:00Z")) shouldBe Some(Instant.parse("2026-11-01T05:30:00Z"))
      overlap.occurrences(Instant.parse("2026-11-01T00:00:00Z"), Instant.parse("2026-11-01T23:00:00Z")) shouldBe
        List(Instant.parse("2026-11-01T05:30:00Z"))
      val every       = Every(5.minutes)
      val anchor      = Instant.parse("2026-11-01T04:00:00Z")
      val occurrences = every.occurrences(anchor, anchor.plusSeconds(3600))
      occurrences should have size 13
      occurrences.last shouldBe anchor.plusSeconds(3600)
      every.nextAfter(anchor, anchor.plusSeconds(3601)) shouldBe Some(anchor.plusSeconds(3900))
    }

    "compute three missed occurrences from Monday to Wednesday and handle a small grace" in {
      val utc       = ZoneId.of("UTC")
      val rule      = Cron("0 9 * * *", utc)
      val monday    = Instant.parse("2026-12-21T09:00:00Z")
      val wednesday = Instant.parse("2026-12-23T10:00:00Z")
      val all       = ScheduleMath.advance(rule, Missed.All, 1.minute, monday, wednesday)
      all.occurrences shouldBe List(
        Instant.parse("2026-12-21T09:00:00Z"),
        Instant.parse("2026-12-22T09:00:00Z"),
        Instant.parse("2026-12-23T09:00:00Z"),
      )
      all.nextAt shouldBe Some(Instant.parse("2026-12-24T09:00:00Z"))
      ScheduleMath.advance(rule, Missed.Once, 1.minute, monday, wednesday).occurrences shouldBe List(Instant.parse("2026-12-23T09:00:00Z"))
      ScheduleMath.advance(rule, Missed.Skip, 1.minute, monday, wednesday).occurrences shouldBe Nil
      val late      = Instant.parse("2026-12-23T09:00:30Z")
      ScheduleMath.advance(rule, Missed.Skip, 1.minute, monday, late).occurrences shouldBe List(Instant.parse("2026-12-23T09:00:00Z"))
      ScheduleMath.advance(rule, Missed.All, 1.minute, monday, late).occurrences should have size 3
    }

    "run handlers, keep the run id and leave unknown kinds untouched" in {
      val (_, errands) = fresh()
      val seen         = new AtomicInteger(0)
      val runner       =
        Runner(errands)
          .handle(letter) { run =>
            IO(seen.incrementAndGet(): Unit)
              .map(_ => run.payload)
              .flatMap(_ => IO.unit)
          }
          .pollEvery(10.millis)
          .reclaimEvery(30.millis)
      val other        = Errand[String]("unknown-kind")
      for
        id           <- errands.enqueueAuto(letter("hello")).map(_.id)
        unknown      <- errands.enqueueAuto(other("quiet")).map(_.id)
        fiber        <- runner.run.start
        _            <- waitUntil(errands.inspect(id).map(_.exists(_.state == RunState.Done)))
        _            <- fiber.cancel
        _             = seen.get() shouldBe 1
        unknownState <- errands.inspect(unknown)
        _             = unknownState.map(_.state) shouldBe Some(RunState.Pending)
      yield succeed
    }

    "use a real codec in the in-memory store and dead-letter a decode failure" in {
      val clock                   = ManualClock()
      val codec                   = new Codec[String, String]:
        def encode(value: String): Either[CodecException, String]   =
          if value.startsWith("bad") then Left(CodecException("cannot encode")) else Right("enc:" + value)
        def decode(encoded: String): Either[CodecException, String] =
          if encoded.startsWith("enc:") then Right(encoded.drop(4)) else Left(CodecException("cannot decode"))
      val errands                 = InMemoryErrands[IO, String](clock)
      given Codec[String, String] = codec
      val bad                     = Errand[String]("bad-decode")
      for
        _     <- errands.enqueueAuto(letter("good"))
        _     <- errands.enqueueAuto(bad("bad-value")).attempt.map(result => result.isLeft shouldBe true)
        taken <- errands.take(1, Set("send-letter"), WorkerId("w"), 30.seconds, includeExpired = false)
        _      = taken.map(_.payload) shouldBe List("enc:good")
        _     <- errands.finish(taken.head)
        none  <- errands.take(10, Set("bad-decode"), WorkerId("w"), 30.seconds, includeExpired = false)
        _      = none shouldBe empty
      yield succeed
    }

    "pass the shared conformance suite" in {
      val (clock, errands) = fresh()
      val suite            = ConformanceSuite[IO, InMemoryTx[Any], String](
        errands,
        duration => IO(clock.advance(duration)),
        List("payload"),
        summon[Codec[String, Any]],
      )(using summon[Effect[IO]], TxContext.none)
      suite.run.map(failures => failures shouldBe empty)
    }

    "pass the shared conformance suite in the strict scope" in {
      val clock   = ManualClock()
      val errands = InMemoryErrands[IO, Any](clock, keyScope = KeyScope.PendingAndRunning)
      val suite   = ConformanceSuite[IO, InMemoryTx[Any], String](
        errands,
        duration => IO(clock.advance(duration)),
        List("payload"),
        summon[Codec[String, Any]],
        keyScope = KeyScope.PendingAndRunning,
      )(using summon[Effect[IO]], TxContext.none)
      suite.run.map(failures => failures shouldBe empty)
    }

    "pass the shared conformance suite with a short retention, deadRetention and dropPayloadOnFinish" in {
      val clock   = ManualClock()
      val errands = InMemoryErrands[IO, Any](clock, retention = 2.hours, deadRetention = Some(2.days), dropPayloadOnFinish = true)
      val suite   = ConformanceSuite[IO, InMemoryTx[Any], String](
        errands,
        duration => IO(clock.advance(duration)),
        List("payload"),
        summon[Codec[String, Any]],
        retention = 2.hours,
        deadRetention = Some(2.days),
        dropPayloadOnFinish = true,
      )(using summon[Effect[IO]], TxContext.none)
      suite.run.map(failures => failures shouldBe empty)
    }
  }

  private def waitUntil(condition: IO[Boolean], attempts: Int = 200): IO[Unit] =
    condition.flatMap {
      case true  => IO.unit
      case false =>
        if attempts <= 0 then IO.raiseError(new AssertionError("condition was not met in time"))
        else IO.sleep(10.millis) *> waitUntil(condition, attempts - 1)
    }
