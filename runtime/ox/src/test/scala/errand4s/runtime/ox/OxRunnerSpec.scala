package errand4s.runtime.ox

import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration.*

import ox.{fork, sleep, supervised}

import bridge4s.DelegatingEffect
import errand4s.testkit.{InMemoryErrands, ManualClock, RunnerBehaviour}
import errand4s.{Effect, Errand, RunState, Runner}

import errand4s.runtime.ox.OxInstances.directEffect
import errand4s.testkit.InMemoryInstances.given

object OxRunnerSpec:

  final class MeasuringStack(effect: Effect[Direct]) extends DelegatingEffect[Direct](effect):
    val depths = AtomicReference(Vector.empty[Int])

    override def monotonic: Direct[FiniteDuration] =
      val depth = Thread.currentThread().getStackTrace.length
      depths.updateAndGet(_ :+ depth): Unit
      effect.monotonic

final class OxRunnerSpec extends RunnerBehaviour[Direct]("ox"):
  def run[A](fa: Direct[A]): A   = supervised(fa)
  def never: Direct[Unit]        = sleep(1.hour)
  def cancelItself: Direct[Unit] = throw InterruptedException("cancelled")

  "A Runner in an ox scope" should {
    "let a handler finish within the grace when the scope ends" in {
      val store   = InMemoryErrands[Direct, Any](ManualClock())
      val started = CountDownLatch(1)
      val steps   = AtomicReference(List.empty[String])
      val job     = Errand[String]("slow")
      val runner  = Runner(store)
        .handle(job) { _ =>
          started.countDown()
          sleep(300.millis)
          val _ = steps.updateAndGet("handled" :: _)
        }
        .pollEvery(10.millis)
        .shutdownGrace(5.seconds)

      val queued = supervised {
        val queued = store.enqueueAuto(job("x"))
        val _      = fork(runner.run)
        started.await()
        queued
      }

      steps.get shouldBe List("handled")
      supervised(store.inspect(queued.id)).map(_.state) shouldBe Some(RunState.Done)
    }

    "poll without growing the stack" in {
      val measuring = OxRunnerSpec.MeasuringStack(directEffect)
      val store     = InMemoryErrands[Direct, Any](ManualClock())
      val job       = Errand[String]("quiet")
      val runner    = Runner(store).handle(job)(_ => ()).pollEvery(10.millis)

      supervised {
        val _ = fork(runner.run(using measuring))
        sleep(1.second)
      }

      val polls = measuring.depths.get
      polls.size should be > 20
      (polls.max - polls(10)) should be < 10
    }
  }
