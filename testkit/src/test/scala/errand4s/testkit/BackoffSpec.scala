package errand4s.testkit

import scala.concurrent.duration.*

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import errand4s.{Backoff, BackoffKind, InvalidBackoff}

final class BackoffSpec extends AnyWordSpec, Matchers:
  "Backoff" should {
    "saturate far attempts instead of overflowing the duration limit" in {
      Backoff.exponential(30.seconds).delayFor(40, 0.0).toMillis should be > 0L
      Backoff.exponential(30.seconds).delayFor(2000, 0.0).toMillis should be > 0L
      Backoff.exponential(30.seconds, max = 6.hours).delayFor(2000, 0.0) shouldBe 6.hours
    }

    "reject an invalid direct constructor or factor" in {
      an[InvalidBackoff] should be thrownBy Backoff(BackoffKind.Exponential, (-5).seconds)
      an[InvalidBackoff] should be thrownBy Backoff(BackoffKind.Exponential, 1.second, factor = 0.5)
      an[InvalidBackoff] should be thrownBy Backoff.fixed(1.second, jitter = 2.0)
    }
  }
