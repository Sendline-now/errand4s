package errand4s

import scala.concurrent.duration.{Duration, FiniteDuration}

final class EnqueueOptions private (val after: FiniteDuration, val key: Option[String], val id: Option[RunId]):
  def withAfter(value: FiniteDuration): EnqueueOptions =
    if value.toMillis < 0 then throw InvalidConfiguration("after must not be negative")
    new EnqueueOptions(value, key, id)

  def withKey(value: String | Option[String]): EnqueueOptions = new EnqueueOptions(after, Keys.normalize(value), id)
  def withoutKey: EnqueueOptions                              = new EnqueueOptions(after, None, id)
  def withId(value: RunId): EnqueueOptions                    = new EnqueueOptions(after, key, Some(value))
  def withoutId: EnqueueOptions                               = new EnqueueOptions(after, key, None)

  override def toString: String = s"EnqueueOptions(after = $after, key = $key, id = $id)"

object EnqueueOptions:
  val default: EnqueueOptions = new EnqueueOptions(Duration.Zero, None, None)

final class HandlerOptions private (val concurrent: Int, val timeout: Option[FiniteDuration], val lease: Option[FiniteDuration]):
  def withConcurrency(value: Int): HandlerOptions =
    if value < 1 then throw InvalidConfiguration("concurrent must be at least 1")
    new HandlerOptions(value, timeout, lease)

  def withTimeout(value: FiniteDuration): HandlerOptions = new HandlerOptions(concurrent, Some(HandlerOptions.checked(value, "timeout")), lease)
  def withoutTimeout: HandlerOptions                     = new HandlerOptions(concurrent, None, lease)
  def withLease(value: FiniteDuration): HandlerOptions   = new HandlerOptions(concurrent, timeout, Some(HandlerOptions.checked(value, "lease")))
  def withoutLease: HandlerOptions                       = new HandlerOptions(concurrent, timeout, None)

  override def toString: String = s"HandlerOptions(concurrent = $concurrent, timeout = $timeout, lease = $lease)"

object HandlerOptions:
  val default: HandlerOptions = new HandlerOptions(1, None, None)

  private[errand4s] def checked(value: FiniteDuration, setting: String): FiniteDuration =
    if value.toMillis < 1 then throw InvalidConfiguration(s"handler $setting must be at least one millisecond")
    value
