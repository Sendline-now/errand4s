package errand4s.runtime.kyo

import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration.*

import kyo.{AllowUnsafe, Duration, KyoApp, Sync}
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import errand4s.{Backoff, Effect, Errand, RunState, Runner, WorkerId}

import errand4s.runtime.kyo.KyoInstances.given
import errand4s.testkit.{InMemoryErrands, ManualClock}
import errand4s.testkit.InMemoryInstances.given

final class KyoInstancesSpec extends AnyWordSpec, Matchers:
  private given AllowUnsafe = AllowUnsafe.embrace.danger

  "KyoInstances" should {
    "start, join, race and run the in-memory store with the Kyo effect type" in {
      val F                    = summon[Effect[KIO]]
      val program: KIO[String] =
        F.flatMap(F.pure(InMemoryErrands[KIO, Any]())) { errands =>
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
      val result               = Sync.Unsafe.evalOrThrow(KyoApp.runAndBlock(Duration.fromScala(5.seconds))(program))
      result should startWith("done-42-")
      result should endWith("(fast)")
    }

    "return from cancel wherever it lands, also before the fiber has begun" in {
      val F                            = summon[Effect[KIO]]
      val opened                       = AtomicInteger(0)
      val closed                       = AtomicInteger(0)
      val used: KIO[Unit]              =
        F.bracketCase(F.delay(opened.incrementAndGet()))(_ => F.sleep(1.minute))((_, _) => F.delay(closed.incrementAndGet(): Unit))
      def cancelOne(n: Int): KIO[Unit] =
        F.flatMap(F.start(used)) { fiber =>
          val pause = n % 3 match
            case 0 => F.sleep(1.milli)
            case 1 => F.delay(Thread.`yield`())
            case _ => F.unit
          F.flatMap(pause)(_ => fiber.cancel)
        }
      Sync.Unsafe.evalOrThrow(KyoApp.runAndBlock(Duration.fromScala(30.seconds))(F.foreach((1 to 2000).toList)(cancelOne)))
      opened.get should be > 0
      closed.get shouldBe opened.get
    }

    "await graceful shutdown and return the in-flight task at the deadline" in {
      val F                                             = summon[Effect[KIO]]
      val store                                         = F.pure(InMemoryErrands[KIO, Any](ManualClock()))
      val program: KIO[(Option[RunState], Option[Int])] =
        F.flatMap(store) { errands =>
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
      val result                                        = Sync.Unsafe.evalOrThrow(KyoApp.runAndBlock(Duration.fromScala(5.seconds))(program))
      result shouldBe (Some(RunState.Pending), Some(0))
    }
  }
