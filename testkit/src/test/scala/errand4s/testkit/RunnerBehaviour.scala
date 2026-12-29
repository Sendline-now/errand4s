package errand4s.testkit

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import scala.concurrent.duration.*

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import errand4s.*

import errand4s.testkit.InMemoryInstances.given

import scala.jdk.CollectionConverters.given

abstract class RunnerBehaviour[F[*]](name: String)(using F: Effect[F]) extends AnyWordSpec, Matchers:

  def run[A](fa: F[A]): A
  def never: F[Unit]
  def cancelItself: F[Unit]

  private type Store = InMemoryErrands[F, Any]

  private final class Events:
    private val seen = ConcurrentLinkedQueue[RunnerEvent]()

    def record(event: RunnerEvent): F[Unit] = F.delay(seen.add(event): Unit)
    def all: List[RunnerEvent]              = seen.asScala.toList
    def names: List[String]                 = all.map(_.productPrefix)
  end Events

  private def hooked(store: Store, hooks: RunnerHooks[F] = RunnerHooks[F]()): Hooked[F, InMemoryTx[Any], Any] = Hooked(store, hooks)

  private def waitFor(condition: => F[Boolean], within: FiniteDuration = 5.seconds): F[Boolean] =
    F.flatMap(F.suspend(condition)) { met =>
      if met then F.pure(true)
      else if within <= Duration.Zero then F.pure(false)
      else F.flatMap(F.sleep(10.millis))(_ => waitFor(condition, within - 10.millis))
    }

  private def isIn(store: Store, id: RunId, state: RunState): F[Boolean] = F.map(store.inspect(id))(_.exists(_.state == state))

  s"A Runner on $name" should {

    "keep a run through one failed heartbeat" in {
      val store  = InMemoryErrands[F, Any](ManualClock())
      val events = Events()
      val beats  = AtomicInteger(0)
      val flaky  = () => F.suspend(if beats.incrementAndGet() == 1 then F.raiseError(RuntimeException("one blip")) else F.unit)
      val job    = Errand[String]("blip")
      val runner = Runner(hooked(store, RunnerHooks(beforeExtend = flaky)))
        .handle(job)(_ => F.sleep(3300.millis))
        .pollEvery(10.millis)
        .lease(3.seconds)
        .writeRetryEvery(100.millis)
        .onEvent(events.record)

      val done = run {
        for
          queued <- store.enqueueAuto(job("x"))
          fiber  <- F.start(runner.run)
          done   <- waitFor(isIn(store, queued.id, RunState.Done), within = 15.seconds)
          _      <- fiber.cancel
        yield done
      }

      done shouldBe true
      beats.get should be > 1
      events.names shouldBe List("Claimed", "Done")
    }

    "cancel the handler once its lease ran out behind a heartbeat that never answers" in {
      val store  = InMemoryErrands[F, Any](ManualClock())
      val events = Events()
      val ended  = AtomicReference(Option.empty[ExitCase])
      val job    = Errand[String]("hang")
      val runner = Runner(hooked(store, RunnerHooks(beforeExtend = () => never)))
        .handle(job)(_ => F.guaranteeCase(F.sleep(1.minute))(exitCase => F.delay(ended.set(Some(exitCase)))))
        .pollEvery(10.millis)
        .lease(300.millis)
        .shutdownGrace(50.millis)
        .onEvent(events.record)

      val cancelled = run {
        for
          _         <- store.enqueueAuto(job("x"))
          fiber     <- F.start(runner.run)
          cancelled <- waitFor(F.delay(ended.get.nonEmpty && events.names.contains("LeaseLost")))
          _         <- fiber.cancel
        yield cancelled
      }

      cancelled shouldBe true
      ended.get shouldBe Some(ExitCase.Canceled)
    }

    "count a handler that cancels itself as a failed attempt, and go on" in {
      val store  = InMemoryErrands[F, Any](ManualClock())
      val job    = Errand[String]("selfish").retry(Backoff.fixed(0.millis), attempts = 1)
      val runner = Runner(hooked(store))
        .handle(job)(run => if run.payload == "cancel" then cancelItself else F.unit)
        .pollEvery(10.millis)
        .shutdownGrace(50.millis)

      val (dead, done) = run {
        for
          first  <- store.enqueueAuto(job("cancel"))
          second <- store.enqueueAuto(job("work"))
          fiber  <- F.start(runner.run)
          dead   <- waitFor(isIn(store, first.id, RunState.Dead))
          done   <- waitFor(isIn(store, second.id, RunState.Done))
          _      <- fiber.cancel
        yield (dead, done)
      }

      dead shouldBe true
      done shouldBe true
    }

    "not mind an observer that throws" in {
      val store  = InMemoryErrands[F, Any](ManualClock())
      val calls  = AtomicInteger(0)
      val job    = Errand[String]("observed")
      val runner = Runner(hooked(store))
        .handle(job)(_ => F.delay(calls.incrementAndGet(): Unit))
        .pollEvery(10.millis)
        .onEvent(event => throw RuntimeException(event.productPrefix))

      val done = run {
        for
          first  <- store.enqueueAuto(job("x"))
          second <- store.enqueueAuto(job("y"))
          fiber  <- F.start(runner.run)
          one    <- waitFor(isIn(store, first.id, RunState.Done))
          two    <- waitFor(isIn(store, second.id, RunState.Done))
          _      <- fiber.cancel
        yield one && two
      }

      done shouldBe true
      calls.get shouldBe 2
    }

    "take the next run as soon as a slot is free, whatever pollEvery says" in {
      val store  = InMemoryErrands[F, Any](ManualClock())
      val calls  = AtomicInteger(0)
      val busy   = Errand[String]("busy")
      val runner = Runner(hooked(store))
        .handle(busy)(_ => F.flatMap(F.sleep(20.millis))(_ => F.delay(calls.incrementAndGet(): Unit)))
        .handle(Errand[String]("idle"))(_ => F.unit)
        .pollEvery(1.minute)

      val done = run {
        for
          _     <- F.foreach(List.tabulate(8)(_.toString))(payload => F.void(store.enqueueAuto(busy(payload))))
          fiber <- F.start(runner.run)
          done  <- waitFor(F.delay(calls.get == 8))
          _     <- fiber.cancel
        yield done
      }

      done shouldBe true
    }

    "start a run that is enqueued in its process while it waits, whatever pollEvery says" in {
      val store  = InMemoryErrands[F, Any](ManualClock())
      val calls  = AtomicInteger(0)
      val job    = Errand[String]("woken")
      val runner = Runner(store)
        .handle(job)(_ => F.delay(calls.incrementAndGet(): Unit))
        .pollEvery(1.minute)

      val done = run {
        for
          fiber <- F.start(runner.run)
          _     <- F.sleep(200.millis)
          _     <- store.enqueueAuto(job("first"))
          first <- waitFor(F.delay(calls.get == 1))
          _     <- store.enqueueAuto(job("second"))
          both  <- waitFor(F.delay(calls.get == 2))
          _     <- fiber.cancel
        yield first && both
      }

      done shouldBe true
    }

    "take over all the runs of a worker that died, without waiting for the next reclaim" in {
      val clock  = ManualClock()
      val store  = InMemoryErrands[F, Any](clock)
      val calls  = AtomicInteger(0)
      val job    = Errand[String]("orphan")
      val runner = Runner(hooked(store)).handle(job)(_ => F.delay(calls.incrementAndGet(): Unit)).pollEvery(20.millis).reclaimEvery(1.minute)

      val done = run {
        for
          _     <- F.foreach(List.tabulate(6)(_.toString))(payload => F.void(store.enqueueAuto(job(payload))))
          _     <- store.take(6, Set("orphan"), WorkerId("died"), 1.second, includeExpired = false)
          _     <- F.delay(clock.advance(2.seconds): Unit)
          fiber <- F.start(runner.run)
          done  <- waitFor(F.delay(calls.get == 6))
          _     <- fiber.cancel
        yield done
      }

      done shouldBe true
    }

    "tell how many runs died with their worker on the last attempt" in {
      val clock  = ManualClock()
      val store  = InMemoryErrands[F, Any](clock)
      val events = Events()
      val job    = Errand[String]("last").retry(Backoff.fixed(0.millis), attempts = 1)
      val runner = Runner(hooked(store)).handle(job)(_ => F.unit).pollEvery(20.millis).onEvent(events.record)

      val told = run {
        for
          _     <- F.foreach(List("x", "y"))(payload => F.void(store.enqueueAuto(job(payload))))
          _     <- store.take(2, Set("last"), WorkerId("died"), 1.second, includeExpired = false)
          _     <- F.delay(clock.advance(2.seconds): Unit)
          fiber <- F.start(runner.run)
          told  <- waitFor(F.delay(events.all.contains(RunnerEvent.Abandoned(2))))
          _     <- fiber.cancel
        yield told
      }

      told shouldBe true
    }

    "give back what it was taking when it was stopped" in {
      val store    = InMemoryErrands[F, Any](ManualClock())
      val taking   = AtomicBoolean(false)
      val answered = AtomicBoolean(false)
      val slow     = () => F.flatMap(F.delay(taking.set(true)))(_ => F.void(waitFor(F.delay(answered.get))))
      val job      = Errand[String]("taken").retry(Backoff.fixed(0.millis), attempts = 1)
      val runner   = Runner(hooked(store, RunnerHooks(afterTake = slow))).handle(job)(_ => F.sleep(1.minute)).pollEvery(10.millis).shutdownGrace(5.seconds)

      val (taken, left) = run {
        for
          queued   <- store.enqueueAuto(job("x"))
          fiber    <- F.start(runner.run)
          taken    <- waitFor(F.delay(taking.get))
          stopping <- F.start(fiber.cancel)
          _        <- F.sleep(300.millis)
          _        <- F.delay(answered.set(true))
          _        <- stopping.join
          left     <- store.inspect(queued.id)
        yield (taken, left)
      }

      taken shouldBe true
      left.map(run => (run.state, run.attempts)) shouldBe Some((RunState.Pending, 0))
    }

    "start no handler once the grace is over, and give back the runs it had just taken" in {
      val store    = InMemoryErrands[F, Any](ManualClock())
      val events   = Events()
      val begun    = AtomicInteger(0)
      val claiming = AtomicBoolean(false)
      val go       = AtomicBoolean(false)
      val job      = Errand[String]("late")
      val runner   = Runner(hooked(store))
        .handle(job, concurrent = 2)(_ => F.flatMap(F.delay(begun.incrementAndGet(): Unit))(_ => F.sleep(1.minute)))
        .pollEvery(10.millis)
        .shutdownGrace(Duration.Zero)
        .onEvent {
          case claimed: RunnerEvent.Claimed =>
            F.flatMap(events.record(claimed))(_ => F.flatMap(F.delay(claiming.set(true)))(_ => F.void(waitFor(F.delay(go.get)))))
          case other                        => events.record(other)
        }

      val (reached, left) = run {
        for
          _        <- F.foreach(List("x", "y"))(payload => F.void(store.enqueueAuto(job(payload))))
          fiber    <- F.start(runner.run)
          reached  <- waitFor(F.delay(claiming.get))
          stopping <- F.start(fiber.cancel)
          _        <- F.sleep(300.millis)
          _        <- F.delay(go.set(true))
          _        <- stopping.join
          left     <- store.stats
          _        <- F.sleep(100.millis)
        yield (reached, left)
      }

      reached shouldBe true
      begun.get shouldBe 0
      (left.running, left.ready) shouldBe (0L, 2L)
      events.names.sorted shouldBe List("Claimed", "Returned")
    }

    "stop when it is told to, even if it never has a reason to sleep" in {
      val store                                          = InMemoryErrands[F, Any](ManualClock())
      val polls                                          = AtomicInteger(0)
      lazy val restless: Hooked[F, InMemoryTx[Any], Any] = hooked(store, RunnerHooks(beforeTake = () => wake))
      def wake: F[Unit]                                  = F.delay {
        polls.incrementAndGet(): Unit
        LocalWakeup.signal(restless)
      }

      val stopped = run {
        for
          fiber   <- F.start(Runner(restless).handle(Errand[String]("restless"))(_ => F.unit).run)
          _       <- waitFor(F.delay(polls.get > 100))
          stopped <- F.race(fiber.cancel, F.sleep(5.seconds))
        yield stopped
      }

      stopped shouldBe Left(())
    }

    "give back all its runs at once when the grace is over" in {
      val store  = InMemoryErrands[F, Any](ManualClock())
      val job    = Errand[String]("many")
      val runner = Runner(hooked(store, RunnerHooks(beforeReturn = () => F.sleep(400.millis))))
        .handle(job, concurrent = 5)(_ => F.sleep(1.minute))
        .pollEvery(10.millis)
        .shutdownGrace(50.millis)

      val (running, took, left) = run {
        for
          _       <- F.foreach(List.tabulate(5)(_.toString))(payload => F.void(store.enqueueAuto(job(payload))))
          fiber   <- F.start(runner.run)
          running <- waitFor(F.map(store.stats)(_.running == 5))
          asked   <- F.monotonic
          _       <- fiber.cancel
          stopped <- F.monotonic
          left    <- store.stats
        yield (running, stopped - asked, left)
      }

      running shouldBe true
      took should be < 1600.millis
      (left.running, left.ready) shouldBe (0L, 5L)
    }
  }
