package errand4s.examples

import scala.concurrent.duration.*

import cats.effect.{IO, IOApp}
import errand4s.*
import errand4s.runtime.cats.CatsInstances.given
import errand4s.testkit.{InMemoryErrands, ManualClock}
import errand4s.testkit.InMemoryInstances.given

object InMemoryExample extends IOApp.Simple:
  def run: IO[Unit] =
    val clock      = ManualClock()
    val errands    = InMemoryErrands[IO, Any](clock)
    val sendLetter = Errand[String]("send-letter").retry(Backoff.exponential(1.second, max = 1.hour), attempts = 8)
    for
      enqueued  <- errands.enqueueAuto(sendLetter("hello"), after = 5.seconds, key = "letter:1")
      _         <- IO.println(s"queued ${enqueued.id}")
      _         <- IO(clock.advance(5.seconds))
      runner    <- IO.pure(
                     Runner(errands)
                       .handle(sendLetter)(run => IO.println(s"delivering ${run.payload} with idempotency key ${run.id}"))
                       .pollEvery(50.millis)
                   )
      fiber     <- runner.run.start
      _         <- IO.sleep(250.millis)
      _         <- fiber.cancel
      inspected <- errands.inspect(enqueued.id)
      _         <- IO.println(s"state: ${inspected.map(_.state)}")
    yield ()
