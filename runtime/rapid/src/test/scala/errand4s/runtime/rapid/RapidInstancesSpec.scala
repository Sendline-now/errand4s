package errand4s.runtime.rapid

import scala.concurrent.duration.*

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import rapid.Task

import errand4s.{Backoff, Effect, Errand, RunState, Runner, WorkerId}

import errand4s.runtime.rapid.RapidInstances.given
import errand4s.testkit.{InMemoryErrands, ManualClock}
import errand4s.testkit.InMemoryInstances.given

final class RapidInstancesSpec extends AnyWordSpec, Matchers:
  "RapidInstances" should {
    "start, join, race and run the in-memory store with rapid.Task" in {
      val F                     = summon[Effect[Task]]
      val program: Task[String] =
        F.flatMap(F.pure(InMemoryErrands[Task, Any]())) { errands =>
          val letter = Errand[String]("letter")
          F.flatMap(errands.enqueueAuto(letter("hello"))) { queued =>
            F.flatMap(errands.take(10, Set("letter"), WorkerId("w"), 30.seconds, includeExpired = false)) { claims =>
              F.flatMap(F.foreach(claims)(claim => F.void(errands.finish(claim)))) { _ =>
                F.flatMap(errands.inspect(queued.id)) { done =>
                  F.flatMap(F.start(F.pure(42))) { fiber =>
                    F.flatMap(fiber.join) { value =>
                      F.map(F.race(F.map(F.sleep(10.millis))(_ => "slow"), F.pure("fast"))) { winner =>
                        s"${done.map(_.state.label).getOrElse("missing")}-$value-$winner"
                      }
                    }
                  }
                }
              }
            }
          }
        }
      val result                = program.sync()
      result should startWith("done-42-")
      result should endWith("(fast)")
    }

    "await graceful shutdown and return the in-flight task at the deadline" in {
      val F                                              = summon[Effect[Task]]
      val program: Task[(Option[RunState], Option[Int])] =
        F.flatMap(F.pure(InMemoryErrands[Task, Any](ManualClock()))) { errands =>
          val job    = Errand[String]("slow").retry(Backoff.fixed(0.millis), attempts = 1)
          val runner = Runner(errands).handle(job)(_ => F.sleep(30.seconds)).pollEvery(10.millis).shutdownGrace(100.millis)
          F.flatMap(errands.enqueueAuto(job("x"))) { queued =>
            F.flatMap(F.start(runner.run)) { fiber =>
              F.flatMap(F.sleep(100.millis)) { _ =>
                F.flatMap(fiber.cancel) { _ =>
                  F.map(errands.inspect(queued.id))(state => (state.map(_.state), state.map(_.attempts)))
                }
              }
            }
          }
        }
      val result                                         = program.sync()
      result shouldBe (Some(RunState.Pending), Some(0))
    }
  }
