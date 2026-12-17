package errand4s

import scala.concurrent.duration.{Duration, FiniteDuration}

final case class EnqueueOptions(
    after: FiniteDuration = Duration.Zero,
    key: String | Option[String] = "",
    id: Option[RunId] = None,
):
  def withAfter(value: FiniteDuration): EnqueueOptions        = copy(after = value)
  def withKey(value: String | Option[String]): EnqueueOptions = copy(key = value)
  def withId(value: RunId): EnqueueOptions                    = copy(id = Some(value))
  def withoutId: EnqueueOptions                               = copy(id = None)

final case class HandlerOptions(
    concurrent: Int = 1,
    timeout: Option[FiniteDuration] = None,
    lease: Option[FiniteDuration] = None,
):
  if concurrent < 1 then throw InvalidConfiguration("concurrent must be at least 1")
  if timeout.exists(_.toMillis < 0) then throw InvalidConfiguration("handler timeout must not be negative")
  if lease.exists(_.toMillis < 0) then throw InvalidConfiguration("handler lease must not be negative")
  def withConcurrency(value: Int): HandlerOptions        = copy(concurrent = value)
  def withTimeout(value: FiniteDuration): HandlerOptions = copy(timeout = Some(value))
  def withoutTimeout: HandlerOptions                     = copy(timeout = None)
  def withLease(value: FiniteDuration): HandlerOptions   = copy(lease = Some(value))
  def withoutLease: HandlerOptions                       = copy(lease = None)
