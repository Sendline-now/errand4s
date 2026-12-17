package errand4s.testkit

import java.time.Instant
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration.FiniteDuration

final class ManualClock(initial: Instant):
  private val current = new AtomicReference[Instant](initial)

  def now: Instant = current.get()

  def advance(duration: FiniteDuration): Unit =
    current.updateAndGet(value => value.plusNanos(duration.toNanos)): Unit

  def set(instant: Instant): Unit = current.set(instant): Unit

object ManualClock:
  val Epoch: Instant                               = Instant.parse("2026-01-01T00:00:00Z")
  def apply(initial: Instant = Epoch): ManualClock = new ManualClock(initial)
