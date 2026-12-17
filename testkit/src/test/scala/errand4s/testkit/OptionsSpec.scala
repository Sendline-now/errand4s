package errand4s.testkit

import scala.concurrent.duration.*

import cats.effect.IO
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import errand4s.*

import errand4s.testkit.InMemoryInstances.given
import errand4s.runtime.cats.CatsInstances.given

final class OptionsSpec extends AnyWordSpec, Matchers:
  private val job = Errand[String]("options")

  "EnqueueOptions" should {
    "start empty and change one setting per with method" in {
      val options = EnqueueOptions.default.withAfter(5.seconds).withKey("feed:1").withId(RunId("letter:1"))
      options.after shouldBe 5.seconds
      options.key shouldBe Some("feed:1")
      options.id shouldBe Some(RunId("letter:1"))
      options.withoutKey.withoutId.key shouldBe None
      EnqueueOptions.default.withKey("").key shouldBe None
    }

    "refuse a negative delay" in {
      an[InvalidConfiguration] should be thrownBy EnqueueOptions.default.withAfter((-1).second)
    }
  }

  "HandlerOptions" should {
    "refuse a zero or sub-millisecond timeout and lease, and fewer than one slot" in {
      an[InvalidConfiguration] should be thrownBy HandlerOptions.default.withTimeout(Duration.Zero)
      an[InvalidConfiguration] should be thrownBy HandlerOptions.default.withLease(500.micros)
      an[InvalidConfiguration] should be thrownBy HandlerOptions.default.withConcurrency(0)
      HandlerOptions.default.withLease(1.milli).lease shouldBe Some(1.milli)
    }
  }

  "Runner.handle" should {
    "refuse an explicit zero lease and a sub-millisecond timeout, and let a plain zero inherit" in {
      val runner = Runner(InMemoryErrands[IO, Any]())
      an[InvalidConfiguration] should be thrownBy runner.handle(job, lease = Some(Duration.Zero))(_ => IO.unit)
      an[InvalidConfiguration] should be thrownBy runner.handle(job, timeout = 10.micros)(_ => IO.unit)
      an[InvalidConfiguration] should be thrownBy runner.handle(job, lease = (-1).second)(_ => IO.unit)
      runner.handle(job, timeout = Duration.Zero, lease = Duration.Zero)(_ => IO.unit).handlers.map(_.lease) shouldBe List(None)
    }

    "take the settings of HandlerOptions in handleWith" in {
      val runner  = Runner(InMemoryErrands[IO, Any]())
      val options = HandlerOptions.default.withConcurrency(3).withTimeout(1.minute).withLease(90.seconds)
      val handler = runner.handleWith(job, options, (_, _) => IO.unit)(_ => IO.unit).handlers.head
      (handler.concurrent, handler.timeout, handler.lease) shouldBe (3, Some(1.minute), Some(90.seconds))
    }
  }
