package errand4s.testkit

import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.testing.scalatest.AsyncIOSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AsyncWordSpec

import errand4s.*
import bridge4s.DelegatingEffect

import errand4s.testkit.InMemoryInstances.given
import errand4s.runtime.cats.CatsInstances.given

final class RunnerSpec extends AsyncWordSpec, AsyncIOSpec, Matchers:
  import RunnerHooks.apply as hooks

  private def waitUntil(condition: IO[Boolean], attempts: Int): IO[Boolean] =
    condition.flatMap {
      case true  => IO.pure(true)
      case false =>
        if attempts <= 0 then IO.pure(false)
        else IO.sleep(10.millis) *> waitUntil(condition, attempts - 1)
    }

  "Runner" should {
    "survive a failed poll and handle a run queued afterwards" in {
      val clock  = ManualClock()
      val store  = InMemoryErrands[IO, Any](clock)
      val polls  = new AtomicInteger(0)
      val calls  = new AtomicInteger(0)
      val hooked = Hooked[IO, InMemoryTx[Any], Any](
        store,
        hooks(beforeTake = () => IO(polls.incrementAndGet()).flatMap(n => if n == 2 then IO.raiseError(new RuntimeException("not primary")) else IO.unit)),
      )
      val job    = Errand[String]("poll-blip")
      val runner = Runner(hooked).handle(job)(_ => IO(calls.incrementAndGet(): Unit)).pollEvery(20.millis)
      for
        fiber <- runner.run.start
        _     <- IO.sleep(150.millis)
        id    <- store.enqueueAuto(job("after"))
        done  <- waitUntil(store.inspect(id.id).map(_.exists(_.state == RunState.Done)), attempts = 200)
        _     <- fiber.cancel
      yield
        done shouldBe true
        polls.get() should be > 2
        calls.get() shouldBe 1
    }

    "advance schedules once per pollEvery, and ask which kinds have work only when it handles more than one" in {
      def busy(errands: List[Errand[String]]): IO[(Int, Int, Int)] =
        val takes                                           = new AtomicInteger(0)
        val advances                                        = new AtomicInteger(0)
        val lookups                                         = new AtomicInteger(0)
        val store                                           = InMemoryErrands[IO, Any](ManualClock())
        lazy val restless: Hooked[IO, InMemoryTx[Any], Any] = Hooked(
          store,
          hooks(
            beforeAdvance = () => IO(advances.incrementAndGet(): Unit),
            beforeActionable = () => IO { lookups.incrementAndGet(); LocalWakeup.signal(restless) },
            beforeTake = () => IO { takes.incrementAndGet(); LocalWakeup.signal(restless) },
          ),
        )
        val runner                                          = errands.foldLeft(Runner(restless))((r, e) => r.handle(e)(_ => IO.unit)).pollEvery(1.minute)
        for
          fiber <- runner.run.start
          _     <- waitUntil(IO(takes.get() + lookups.get() > 200), attempts = 500)
          _     <- fiber.cancel
        yield (takes.get(), advances.get(), lookups.get())

      for
        one <- busy(List(Errand[String]("alone")))
        two <- busy(List(Errand[String]("first"), Errand[String]("second")))
      yield
        one._1 should be > 200
        one._2 shouldBe 1
        one._3 shouldBe 0
        two._2 shouldBe 1
        two._3 should be > 200
    }

    "go on advancing schedules, once per pollEvery, while its only slot is busy" in {
      val advances = new AtomicInteger(0)
      val takes    = new AtomicInteger(0)
      val store    = InMemoryErrands[IO, Any](ManualClock())
      val hooked   = Hooked[IO, InMemoryTx[Any], Any](
        store,
        hooks(
          beforeAdvance = () => IO(advances.incrementAndGet()).flatMap(n => if n == 3 then IO.raiseError(new RuntimeException("not primary")) else IO.unit),
          beforeTake = () => IO(takes.incrementAndGet(): Unit),
        ),
      )
      val job      = Errand[String]("long")
      val runner   = Runner(hooked).handle(job)(_ => IO.never).pollEvery(50.millis).shutdownGrace(10.millis)
      for
        _       <- store.enqueueAuto(job("x"))
        fiber   <- runner.run.start
        _       <- waitUntil(store.running(Set("long"), 1).map(_.nonEmpty), attempts = 200)
        before  <- IO(takes.get())
        started <- IO.monotonic
        reached <- waitUntil(IO(advances.get() >= 6), attempts = 500)
        ended   <- IO.monotonic
        after   <- IO(takes.get())
        _       <- fiber.cancel
      yield
        reached shouldBe true
        after shouldBe before
        advances.get().toLong should be <= (ended - started).toMillis / 50 + 3
    }

    "retry a failed finish write without calling the handler again" in {
      val clock    = ManualClock()
      val store    = InMemoryErrands[IO, Any](clock)
      val finishes = new AtomicInteger(0)
      val calls    = new AtomicInteger(0)
      val hooked   = Hooked[IO, InMemoryTx[Any], Any](
        store,
        hooks(beforeFinish = () => IO(finishes.incrementAndGet()).flatMap(n => if n == 1 then IO.raiseError(new RuntimeException("socket closed")) else IO.unit)),
      )
      val job      = Errand[String]("finish-retry").retry(Backoff.fixed(0.millis), attempts = 3)
      val runner   = Runner(hooked).handle(job)(_ => IO(calls.incrementAndGet(): Unit)).pollEvery(10.millis).reclaimEvery(20.millis)
      for
        id    <- store.enqueueAuto(job("x"))
        fiber <- runner.run.start
        done  <- waitUntil(store.inspect(id.id).map(_.exists(_.state == RunState.Done)), attempts = 200)
        _     <- fiber.cancel
      yield
        done shouldBe true
        finishes.get() should be >= 2
        calls.get() shouldBe 1
    }

    "drain ten instant runs faster than one per poll at concurrency one" in {
      val store  = InMemoryErrands[IO, Any](ManualClock())
      val calls  = new AtomicInteger(0)
      val job    = Errand[String]("fast-drain")
      val runner = Runner(store).handle(job)(_ => IO(calls.incrementAndGet(): Unit)).pollEvery(300.millis)
      for
        start <- IO.monotonic
        _     <- (1 to 10).toList.foldLeft(IO.unit)((acc, n) => acc *> store.enqueueAuto(job(s"p$n")).void)
        fiber <- runner.run.start
        done  <- waitUntil(IO(calls.get() >= 10), attempts = 400)
        end   <- IO.monotonic
        _     <- fiber.cancel
      yield
        done shouldBe true
        (end - start).toMillis should be < 1000L
    }

    "record a decoder that throws as a dead run" in {
      val store                   = InMemoryErrands[IO, String](ManualClock())
      val throwing                = new Codec[String, String]:
        def encode(value: String): Either[CodecException, String]   = Right(value)
        def decode(encoded: String): Either[CodecException, String] = throw new RuntimeException("decoder blew up")
      given Codec[String, String] = throwing
      val job                     = Errand[String]("throwing-decoder").retry(Backoff.fixed(0.millis), attempts = 2)
      val runner                  = Runner(store).handle(job)(_ => IO.unit).pollEvery(10.millis)
      for
        id    <- store.enqueueAuto(job("x"))
        fiber <- runner.run.start
        dead  <- waitUntil(store.inspect(id.id).map(_.exists(_.state == RunState.Dead)), attempts = 200)
        state <- store.inspect(id.id)
        _     <- fiber.cancel
      yield
        dead shouldBe true
        state.flatMap(_.lastError).map(_.kind) shouldBe Some(FailureKind.Decode)
    }

    "return running work at the shutdown deadline without waiting for an uncancelable handler" in {
      val store  = InMemoryErrands[IO, Any](ManualClock())
      val job    = Errand[String]("uncancelable").retry(Backoff.fixed(0.millis), attempts = 1)
      val runner = Runner(store)
        .handle(job)(_ => IO.uncancelable(_ => IO.sleep(1.second)))
        .pollEvery(10.millis)
        .shutdownGrace(100.millis)
      for
        id      <- store.enqueueAuto(job("x"))
        fiber   <- runner.run.start
        running <- waitUntil(store.inspect(id.id).map(_.exists(_.state == RunState.Running)), attempts = 200)
        start   <- IO.monotonic
        _       <- fiber.cancel
        end     <- IO.monotonic
        state   <- store.inspect(id.id)
      yield
        running shouldBe true
        (end - start).toMillis should be < 600L
        state.map(_.state) shouldBe Some(RunState.Pending)
        state.map(_.attempts) shouldBe Some(0)
    }

    "cancel a handler when renewing its lease keeps failing" in {
      val store  = InMemoryErrands[IO, Any](ManualClock())
      val seen   = new AtomicReference[String]("still running")
      val hooked = Hooked[IO, InMemoryTx[Any], Any](
        store,
        hooks(beforeExtend = () => IO.raiseError(new RuntimeException("lease write unreachable"))),
      )
      val job    = Errand[String]("extend-fails")
      val runner = Runner(hooked)
        .handle(job)(_ => IO.sleep(30.seconds).guaranteeCase(exit => IO(seen.set(exit.toString))))
        .pollEvery(10.millis)
        .lease(100.millis)
        .shutdownGrace(100.millis)
      for
        id    <- store.enqueueAuto(job("x"))
        fiber <- runner.run.start
        _     <- waitUntil(store.inspect(id.id).map(_.exists(_.state == RunState.Running)), attempts = 200)
        gone  <- waitUntil(IO(seen.get() != "still running"), attempts = 200)
        _     <- fiber.cancel
      yield
        gone shouldBe true
        seen.get() should include("Canceled")
    }

    "turn a handler that exceeds its timeout into a retryable failure" in {
      val store  = InMemoryErrands[IO, Any](ManualClock())
      val job    = Errand[String]("timeout").retry(Backoff.fixed(0.millis), attempts = 2)
      val runner = Runner(store)
        .handle(job)(_ => IO.sleep(2.seconds))
        .withHandlerTimeout(50.millis)
        .pollEvery(10.millis)
      for
        id    <- store.enqueueAuto(job("x"))
        fiber <- runner.run.start
        dead  <- waitUntil(store.inspect(id.id).map(_.exists(_.state == RunState.Dead)), attempts = 300)
        state <- store.inspect(id.id)
        _     <- fiber.cancel
      yield
        dead shouldBe true
        state.map(_.attempts) shouldBe Some(2)
        state.flatMap(_.lastError).map(_.kind) shouldBe Some(FailureKind.Handler)
    }

    "wake an idle Runner soon after a local enqueue" in {
      val store  = InMemoryErrands[IO, Any](ManualClock())
      val job    = Errand[String]("local-wake")
      val runner = Runner(store)
        .handle(job)(_ => IO.unit)
        .pollEvery(5.seconds)
      for
        fiber <- runner.run.start
        _     <- IO.sleep(100.millis)
        id    <- store.enqueueAuto(job("x"))
        done  <- waitUntil(store.inspect(id.id).map(_.exists(_.state == RunState.Done)), attempts = 100)
        _     <- fiber.cancel
      yield done shouldBe true
    }

    "stop in bounded time when the store no longer answers" in {
      val store  = InMemoryErrands[IO, Any](ManualClock())
      val hooked = Hooked[IO, InMemoryTx[Any], Any](store, hooks[IO](beforeReturn = () => IO.never))
      val job    = Errand[String]("silent-store")
      val runner = Runner(hooked).handle(job)(_ => IO.sleep(1.minute)).pollEvery(10.millis).shutdownGrace(50.millis)
      for
        id      <- store.enqueueAuto(job("x"))
        fiber   <- runner.run.start
        running <- waitUntil(store.inspect(id.id).map(_.exists(_.state == RunState.Running)), attempts = 200)
        took    <- fiber.cancel.timed.map(_._1)
      yield
        running shouldBe true
        took.toMillis should be < 9000L
    }

    "leave no error handler behind after a poll" in {
      val counting = new HandlerDepth(summon[Effect[IO]])
      val polls    = new AtomicInteger(0)
      val store    = InMemoryErrands[IO, Any](ManualClock())
      val hooked   = Hooked[IO, InMemoryTx[Any], Any](
        store,
        hooks[IO](beforeTake = () => IO(polls.incrementAndGet()).flatMap(n => IO.raiseWhen(n % 3 == 0)(RuntimeException("not primary")))),
      )
      val runner   = Runner(hooked).handle(Errand[String]("idle"))(_ => IO.unit).pollEvery(1.millis)
      for
        fiber  <- runner.run(using counting).start
        polled <- waitUntil(IO(polls.get() >= 300), attempts = 1000)
        depth  <- IO(counting.deepest.get())
        _      <- fiber.cancel
      yield
        polled shouldBe true
        depth should be < 20
    }

    "keep the slot when a codec throws and onDead is set, so the next run is still handled" in {
      val store   = InMemoryErrands[IO, Any](ManualClock())
      val handled = new AtomicInteger(0)
      val job     = Errand[String]("throwing-codec").retry(Backoff.fixed(0.millis), attempts = 1)
      val broken  = Codec[String, Any](
        value => Right(value),
        encoded => if encoded == "bad" then throw IllegalStateException("broken codec") else Right(encoded.asInstanceOf[String]),
      )
      val runner  = Runner(store)
        .handle(job, concurrent = 1, onDead = Some((_, _) => IO.unit))(_ => IO(handled.incrementAndGet(): Unit))(using summon[Effect[IO]], broken)
        .pollEvery(10.millis)
      for
        fiber <- runner.run.start
        bad   <- store.enqueueAuto(job("bad"))
        dead  <- waitUntil(store.inspect(bad.id).map(_.exists(_.state == RunState.Dead)), attempts = 300)
        good  <- store.enqueueAuto(job("good"))
        done  <- waitUntil(store.inspect(good.id).map(_.exists(_.state == RunState.Done)), attempts = 300)
        error <- store.inspect(bad.id).map(_.flatMap(_.lastError).map(_.kind))
        _     <- fiber.cancel
      yield
        dead shouldBe true
        done shouldBe true
        error shouldBe Some(FailureKind.Decode)
        handled.get() shouldBe 1
    }

    "return from runDue after maxClaims runs when a handler keeps enqueuing its own errand" in {
      val store  = InMemoryErrands[IO, Any](ManualClock())
      val job    = Errand[String]("again")
      val calls  = new AtomicInteger(0)
      val runner = Runner(store).handle(job)(_ => IO(calls.incrementAndGet()) *> store.enqueueAuto(job("next")).void)
      for
        _       <- store.enqueueAuto(job("first"))
        claimed <- runner.runDue(5).timeout(10.seconds)
        left    <- store.pending(Set("again"), 10)
      yield
        claimed shouldBe 5
        calls.get() shouldBe 5
        left.size shouldBe 1
    }

    "cancel the handlers that runDue started and return their runs when runDue is cancelled" in {
      val store     = InMemoryErrands[IO, Any](ManualClock())
      val job       = Errand[String]("stuck")
      val begun     = new AtomicInteger(0)
      val cancelled = new AtomicInteger(0)
      val stuck     = IO.uncancelable(poll => IO(begun.incrementAndGet()) *> poll(IO.never[Unit]).onCancel(IO(cancelled.incrementAndGet()).void))
      val runner    = Runner(store).handle(job)(_ => stuck).shutdownGrace(Duration.Zero)
      for
        queued  <- store.enqueueAuto(job("x"))
        fiber   <- runner.runDue.start
        running <- waitUntil(IO(begun.get() == 1), attempts = 200)
        _       <- fiber.cancel
        state   <- store.inspect(queued.id)
        stopped <- waitUntil(IO(cancelled.get() == 1), attempts = 200)
      yield
        running shouldBe true
        stopped shouldBe true
        state.map(run => run.state -> run.attempts) shouldBe Some(RunState.Pending -> 0)
    }

    "report an onDead callback that fails as OnDeadFailed with its error class" in {
      val store  = InMemoryErrands[IO, Any](ManualClock())
      val seen   = new AtomicReference[List[RunnerEvent]](Nil)
      val job    = Errand[String]("failing-callback").retry(Backoff.fixed(0.millis), attempts = 1)
      val runner = Runner(store)
        .handle(job, onDead = Some((_, _) => IO.raiseError(IllegalStateException("callback broke"))))(_ => IO.raiseError(Permanent("never")))
        .onEvent(event => IO(seen.updateAndGet(event :: _)).void)
      for
        queued  <- store.enqueueAuto(job("x"))
        claimed <- runner.runDue
      yield
        claimed shouldBe 1
        seen.get() should contain(RunnerEvent.OnDeadFailed("failing-callback", queued.id, "java.lang.IllegalStateException"))
    }

    "refuse a runDue limit below one" in {
      Runner(InMemoryErrands[IO, Any]()).handle(Errand[String]("none"))(_ => IO.unit).runDue(0).attempt.map { result =>
        result.left.toOption.map(_.getClass) shouldBe Some(classOf[InvalidConfiguration])
      }
    }
  }

private final class HandlerDepth(inner: Effect[IO]) extends DelegatingEffect[IO](inner):
  private val open = new AtomicInteger(0)
  val deepest      = new AtomicInteger(0)

  private def entered[A](fa: IO[A]): IO[A] =
    IO(deepest.accumulateAndGet(open.incrementAndGet(), (left, right) => math.max(left, right))) *> fa.guarantee(IO(open.decrementAndGet()).void)

  override def handleErrorWith[A](fa: IO[A])(f: Throwable => IO[A]): IO[A]         = super.handleErrorWith(entered(fa))(f)
  override def attempt[A](fa: IO[A]): IO[Either[Throwable, A]]                     = super.attempt(entered(fa))
  override def attemptAll[A](fa: IO[A]): IO[Either[Throwable, A]]                  = super.attemptAll(entered(fa))
  override def guaranteeCase[A](fa: IO[A])(finalizer: ExitCase => IO[Unit]): IO[A] = super.guaranteeCase(entered(fa))(finalizer)
