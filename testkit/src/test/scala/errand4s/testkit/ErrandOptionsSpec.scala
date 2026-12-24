package errand4s.testkit

import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.testing.scalatest.AsyncIOSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AsyncWordSpec

import errand4s.*

import errand4s.runtime.cats.CatsInstances.given
import errand4s.testkit.InMemoryInstances.given

final class ErrandOptionsSpec extends AsyncWordSpec, AsyncIOSpec, Matchers:
  private def waitUntil(condition: IO[Boolean], attempts: Int = 200): IO[Boolean] =
    condition.flatMap {
      case true  => IO.pure(true)
      case false => if attempts <= 0 then IO.pure(false) else IO.sleep(10.millis) *> waitUntil(condition, attempts - 1)
    }

  "Errand and store options" should {
    "let the caller choose an id and report the state of an existing run" in {
      val store = InMemoryErrands[IO, Any](ManualClock())
      val job   = Errand[String]("fixed-id").retry(Backoff.fixed(0.millis), attempts = 1)
      val id    = RunId("letter:42")
      for
        first <- store.enqueueAuto(job("x"), id = id)
        taken <- store.take(1, Set("fixed-id"), WorkerId("w"), 30.seconds, false)
        _     <- store.finish(taken.head)
        again <- store.enqueueAuto(job("y"), id = id)
      yield
        first shouldBe Enqueued.Queued(id)
        first.state shouldBe RunState.Pending
        again shouldBe Enqueued.AlreadyQueued(id, RunState.Done)
        again.state shouldBe RunState.Done
        again.isNew shouldBe false
    }

    "override timeout and lease per handler" in {
      val store  = InMemoryErrands[IO, Any](ManualClock())
      val job    = Errand[String]("per-handler").retry(Backoff.fixed(0.millis), attempts = 1)
      val runner = Runner(store)
        .handle(job, timeout = 50.millis, lease = 100.millis)(_ => IO.sleep(2.seconds))
        .pollEvery(10.millis)
      for
        id    <- store.enqueueAuto(job("x"))
        fiber <- runner.run.start
        dead  <- waitUntil(store.inspect(id.id).map(_.exists(_.state == RunState.Dead)))
        state <- store.inspect(id.id)
        _     <- fiber.cancel
      yield
        dead shouldBe true
        state.flatMap(_.lastError).map(_.kind) shouldBe Some(FailureKind.Handler)
    }

    "call onDead once with the decoded run and the failure" in {
      val store  = InMemoryErrands[IO, Any](ManualClock())
      val seen   = new AtomicReference[Option[(String, FailureKind)]](None)
      val calls  = new AtomicReference(0)
      val job    = Errand[String]("on-dead").retry(Backoff.fixed(0.millis), attempts = 2)
      val runner = Runner(store)
        .handle(
          job,
          onDead = Some((run, failure) =>
            IO {
              seen.set(Some(run.payload -> failure.kind))
              calls.updateAndGet(_ + 1)
              ()
            }
          )
        )(_ => IO.raiseError(Permanent("never")))
        .pollEvery(10.millis)
      for
        id    <- store.enqueueAuto(job("payload"))
        fiber <- runner.run.start
        dead  <- waitUntil(store.inspect(id.id).map(_.exists(_.state == RunState.Dead)))
        _     <- IO.sleep(50.millis)
        _     <- fiber.cancel
      yield
        dead shouldBe true
        seen.get() shouldBe Some("payload" -> FailureKind.Permanent)
        calls.get() shouldBe 1
    }

    "run only due work in runDue and return how many runs it processed" in {
      val clock  = ManualClock()
      val store  = InMemoryErrands[IO, Any](clock)
      val job    = Errand[String]("due").retry(Backoff.fixed(0.millis), attempts = 1)
      val calls  = new AtomicReference(0)
      val runner = Runner(store).handle(job)(_ => IO(calls.updateAndGet(_ + 1): Unit))
      for
        _     <- (1 to 3).toList.foldLeft(IO.unit)((acc, i) => acc *> store.enqueueAuto(job(s"$i")).void)
        _     <- store.enqueueAuto(job("later"), after = 1.hour)
        count <- runner.runDue
        all   <- store.pending(Set("due"), 10)
      yield
        count shouldBe 3
        calls.get() shouldBe 3
        all.map(_.payload) shouldBe List("later")
    }

    "apply a stricter per-errand key scope over the default store scope" in {
      val store  = InMemoryErrands[IO, Any](ManualClock())
      val plain  = Errand[String]("plain-key")
      val strict = Errand[String]("strict-key").withKeyScope(KeyScope.PendingAndRunning)
      for
        _           <- store.enqueueAuto(plain("a"), key = "k")
        _           <- store.enqueueAuto(strict("a"), key = "k")
        plainClaim  <- store.take(1, Set("plain-key"), WorkerId("w"), 30.seconds, false).map(_.head)
        strictClaim <- store.take(1, Set("strict-key"), WorkerId("w"), 30.seconds, false).map(_.head)
        plainNext   <- store.enqueueAuto(plain("b"), key = "k")
        strictNext  <- store.enqueueAuto(strict("b"), key = "k")
        _           <- store.finish(plainClaim)
        _           <- store.finish(strictClaim)
      yield
        plainNext.isNew shouldBe true
        strictNext shouldBe Enqueued.AlreadyQueued(strictClaim.id, RunState.Running)
    }

    "remove schedules that are not in the keep set" in {
      val store = InMemoryErrands[IO, Any](ManualClock())
      val job   = Errand[Unit]("cleanup")
      for
        _       <- store.scheduleUnitAuto(job, Every(1.minute), id = Some(ScheduleId("keep")))
        _       <- store.scheduleUnitAuto(job, Every(2.minutes), id = Some(ScheduleId("remove")))
        removed <- store.unscheduleExceptAuto(Set(ScheduleId("keep")))
        left    <- store.schedules(Set.empty, 10)
      yield
        removed shouldBe 1
        left.map(_.id) shouldBe List(ScheduleId("keep"))
    }

    "drop a done payload when configured and expire dead runs after deadRetention" in {
      val clock = ManualClock()
      val store = InMemoryErrands[IO, Any](clock, deadRetention = Some(2.days), dropPayloadOnFinish = true)
      val job   = Errand[String]("cleanup").retry(Backoff.fixed(0.millis), attempts = 1)
      for
        doneId    <- store.enqueueAuto(job("secret"))
        doneClaim <- store.take(1, Set("cleanup"), WorkerId("w"), 30.seconds, false).map(_.head)
        _         <- store.finish(doneClaim)
        done      <- store.inspect(doneId.id)
        deadId    <- store.enqueueAuto(job("secret"))
        deadClaim <- store.take(1, Set("cleanup"), WorkerId("w"), 30.seconds, false).map(_.head)
        _         <- store.fail(deadClaim, Failure(FailureKind.Permanent, "no"), None)
        dead      <- store.inspect(deadId.id)
      yield
        done.exists(_.payload == null) shouldBe true
        done.flatMap(_.expiresAt).isDefined shouldBe true
        dead.flatMap(_.expiresAt) shouldBe Some(clock.now.plusNanos(2.days.toNanos))
    }

    "use a retention set on the errand instead of the store default" in {
      val clock = ManualClock()
      val store = InMemoryErrands[IO, Any](clock)
      val job   = Errand[String]("short-lived").withRetention(1.hour)
      for
        id    <- store.enqueueAuto(job("x"))
        claim <- store.take(1, Set("short-lived"), WorkerId("w"), 30.seconds, false).map(_.head)
        _     <- store.finish(claim)
        done  <- store.inspect(id.id)
      yield done.flatMap(_.expiresAt) shouldBe Some(clock.now.plusNanos(1.hour.toNanos))
    }
  }
