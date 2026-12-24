package errand4s.logging

import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import logging4s.core.{Level, LoggableValue, Logging, LoggingContext, Position}
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import errand4s.{FailureKind, RunId, RunnerEvent}

final class ErrandLoggingSpec extends AnyWordSpec, Matchers:
  private final class CapturingLogging extends Logging[IO]:
    val messages = new AtomicReference[List[(Level, String)]](Nil)

    def withContext(context: LoggingContext): Logging[IO] = this

    def emit(level: Level, message: String, cause: Option[Throwable], values: Seq[LoggableValue])(using Position): IO[Unit] =
      IO(messages.updateAndGet(old => (level, message) :: old): Unit)

    def enabled(level: Level): Boolean = true

    def unit: IO[Unit] = IO.unit

  "ErrandLogging" should {
    "map Runner events to safe log messages without payloads" in {
      val logger  = CapturingLogging()
      val logging = ErrandLogging[IO](using logger)
      val program = for
        _ <- logging.observer.onEvent(RunnerEvent.Claimed("send-letter", RunId("id-1"), 1, 3))
        _ <- logging.observer.onEvent(RunnerEvent.Retried("send-letter", RunId("id-1"), 1, 3, 10.millis, 1.second, "java.lang.RuntimeException"))
        _ <- logging.observer.onEvent(RunnerEvent.Done("send-letter", RunId("id-1"), 2, 3, 20.millis))
        _ <- logging.observer.onEvent(RunnerEvent.Dead("send-letter", RunId("id-1"), 2, 3, 20.millis, FailureKind.Handler, "java.lang.RuntimeException"))
        _ <- logging.observer.onEvent(RunnerEvent.LeaseLost("send-letter", RunId("id-1"), 2, 3))
        _ <- logging.observer.onEvent(RunnerEvent.Returned("send-letter", RunId("id-1"), 2, 3))
        _ <- logging.observer.onEvent(RunnerEvent.OnDeadFailed("send-letter", RunId("id-1"), "java.lang.IllegalStateException"))
        _ <- logging.observer.onEvent(RunnerEvent.PollFailed(new RuntimeException("secret message")))
      yield
        val records = logger.messages.get.map(_._2)
        records should contain("errand claimed")
        records should contain("errand done")
        records should contain("errand retry")
        records should contain("errand dead")
        records should contain("errand lease lost")
        records should contain("errand returned at shutdown")
        records should contain("errand onDead failed")
        records should contain("errand poll failed")
        records should not contain "secret message"
      program.unsafeRunSync()
    }
  }
