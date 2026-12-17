package errand4s.testkit

import java.time.Instant

import scala.concurrent.duration.*

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import errand4s.{Every, Missed, ScheduleMath}

final class ScheduleBacklogSpec extends AnyWordSpec, Matchers:
  "ScheduleMath" should {
    "handle a twelve-day backlog of a one-second Every without building the whole list" in {
      val from    = Instant.parse("2026-01-01T00:00:00Z")
      val through = from.plusSeconds(12L * 24 * 3600)
      val rule    = Every(1.second)

      val skipped = ScheduleMath.advanceChunk(rule, Missed.Skip, 1.minute, from, through, 1000)
      skipped.occurrences should have size 60
      skipped.nextAt shouldBe Some(through.plusSeconds(1))

      val once = ScheduleMath.advanceChunk(rule, Missed.Once, 1.minute, from, through, 1000)
      once.occurrences should have size 61
      once.occurrences should contain(through)
      once.occurrences should contain(through.minusSeconds(60))

      val firstChunk = ScheduleMath.advanceChunk(rule, Missed.All, 1.minute, from, through, 1000)
      firstChunk.occurrences should have size 1000
      firstChunk.occurrences.head shouldBe from
      firstChunk.nextAt shouldBe None
      firstChunk.nextFrom shouldBe Some(from.plusSeconds(1000))
    }
  }
