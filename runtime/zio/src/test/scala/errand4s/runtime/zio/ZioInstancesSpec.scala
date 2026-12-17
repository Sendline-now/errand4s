package errand4s.runtime.zio

import scala.concurrent.duration.*

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import zio.{Runtime, Task, Unsafe, ZIO}

import errand4s.{Backoff, Effect, Errand, RunState, Runner, WorkerId}

import errand4s.runtime.zio.ZioInstances.given
import errand4s.testkit.{InMemoryErrands, ManualClock}
import errand4s.testkit.InMemoryInstances.given

final class ZioInstancesSpec extends AnyWordSpec, Matchers:
  "ZioInstances" should {
    "start, join, race and run the in-memory Runner with zio.Task" in {
      val F                     = summon[Effect[Task]]
      val program: Task[String] =
        for
          errands <- F.pure(InMemoryErrands[Task, Any]())
          letter   = Errand[String]("letter")
          queued  <- errands.enqueueAuto(letter("hello"))
          claims  <- errands.take(10, Set("letter"), WorkerId("w"), 30.seconds, includeExpired = false)
          _       <- F.foreach(claims)(claim => F.void(errands.finish(claim)))
          done    <- errands.inspect(queued.id)
          fiber   <- F.start(ZIO.succeed(42))
          value   <- fiber.join
          winner  <- F.race(ZIO.sleep(zio.Duration.fromScala(10.millis)).as("slow"), ZIO.succeed("fast"))
        yield s"${done.map(_.state.label).getOrElse("missing")}-$value-$winner"
      val result                = Unsafe.unsafe { unsafe ?=>
        Runtime.default.unsafe.run(program).getOrThrow()
      }
      result should startWith("done-42-")
      result should endWith("(fast)")
    }

    "run a ZIO defect as a managed handler failure" in {
      val F                                                               = summon[Effect[Task]]
      def waitFor(condition: Task[Boolean], attempts: Int): Task[Boolean] =
        condition.flatMap {
          case true  => ZIO.succeed(true)
          case false => if attempts <= 0 then ZIO.succeed(false) else ZIO.sleep(zio.Duration.fromMillis(10)).as(true).flatMap(_ => waitFor(condition, attempts - 1))
        }
      val program: Task[(Boolean, Option[String], Option[Int])]           =
        for
          store  <- F.pure(InMemoryErrands[Task, Any](ManualClock()))
          job     = Errand[String]("defect").retry(Backoff.fixed(0.millis), attempts = 2)
          runner  = Runner(store).handle(job)(_ => ZIO.die(new RuntimeException("defect"))).pollEvery(20.millis)
          queued <- store.enqueueAuto(job("x"))
          fiber  <- F.start(runner.run)
          done   <- waitFor(store.inspect(queued.id).map(_.exists(_.state == RunState.Dead)), 200)
          _      <- fiber.cancel
          state  <- store.inspect(queued.id)
        yield (done, state.flatMap(_.lastError).map(_.kind.toString), state.map(_.attempts))
      val result                                                          = Unsafe.unsafe { unsafe ?=>
        Runtime.default.unsafe.run(program).getOrThrow()
      }
      result shouldBe (true, Some("Handler"), Some(2))
    }

    "gracefully cancel a Runner and return the in-flight task at the deadline" in {
      val F                                                      = summon[Effect[Task]]
      val program: Task[(String, Option[RunState], Option[Int])] =
        for
          store   <- F.pure(InMemoryErrands[Task, Any](ManualClock()))
          job      = Errand[String]("slow").retry(Backoff.fixed(0.millis), attempts = 1)
          runner   = Runner(store).handle(job)(_ => ZIO.sleep(zio.Duration.fromMillis(30000))).pollEvery(10.millis).shutdownGrace(100.millis)
          queued  <- store.enqueueAuto(job("x"))
          fiber   <- F.start(runner.run)
          started <- ZIO.sleep(zio.Duration.fromMillis(80)).as(true)
          _       <- fiber.cancel
          state   <- store.inspect(queued.id)
        yield ("started=" + started, state.map(_.state), state.map(_.attempts))
      val result                                                 = Unsafe.unsafe { unsafe ?=>
        Runtime.default.unsafe.run(program).getOrThrow()
      }
      result shouldBe ("started=true", Some(RunState.Pending), Some(0))
    }
  }
