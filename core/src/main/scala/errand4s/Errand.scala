package errand4s

import java.time.Instant
import java.util.concurrent.TimeUnit

import scala.concurrent.duration.FiniteDuration

enum BackoffKind:
  case Exponential
  case Fixed

final case class Backoff(
    kind: BackoffKind,
    initial: FiniteDuration,
    factor: Double = 2.0,
    max: Option[FiniteDuration] = None,
    jitter: Double = 0.5,
):
  if initial.toMillis < 0 then throw InvalidBackoff("backoff initial delay must not be negative")
  if max.exists(_.toMillis < 0) then throw InvalidBackoff("backoff max delay must not be negative")
  if factor < 1.0 then throw InvalidBackoff("backoff factor must be at least 1")
  if jitter < 0.0 || jitter > 1.0 then throw InvalidBackoff("backoff jitter must be between 0 and 1")

  def delayFor(attempt: Int, random: Double): FiniteDuration =
    val step      = math.max(1, attempt)
    val base      = kind match
      case BackoffKind.Fixed       => initial.toMillis.toDouble
      case BackoffKind.Exponential =>
        val raw = initial.toMillis.toDouble * math.pow(math.max(1.0, factor), (step - 1).toDouble)
        max match
          case Some(limit) => math.min(raw, limit.toMillis.toDouble)
          case None        => raw
    val maxMillis = (Long.MaxValue / 1000000L).toDouble
    val capped    = max match
      case Some(limit) => math.min(base, limit.toMillis.toDouble)
      case None        => math.min(base, maxMillis)
    val bounded   = math.min(capped, maxMillis)
    val safe      = if bounded.isNaN || bounded <= 0.0 then 0.0 else bounded
    val r         = math.max(0.0, math.min(1.0, random))
    val ms        = safe * (1.0 - jitter * r)
    FiniteDuration(math.max(0L, math.round(ms)), TimeUnit.MILLISECONDS)

object Backoff:
  val default: Backoff = exponential(FiniteDuration(30, TimeUnit.SECONDS), factor = 2.0, jitter = 0.5)

  def exponential(
      initial: FiniteDuration,
      factor: Double,
      jitter: Double,
  ): Backoff =
    Backoff(BackoffKind.Exponential, initial, factor, None, jitter)

  def exponential(initial: FiniteDuration): Backoff =
    Backoff(BackoffKind.Exponential, initial, 2.0, None, 0.5)

  def exponential(initial: FiniteDuration, max: FiniteDuration, factor: Double = 2.0, jitter: Double = 0.5): Backoff =
    Backoff(BackoffKind.Exponential, initial, factor, Some(max), jitter)

  def fixed(delay: FiniteDuration, jitter: Double = 0.5): Backoff =
    if delay.toMillis < 0 then throw InvalidBackoff("backoff delay must not be negative")
    Backoff(BackoffKind.Fixed, delay, 1.0, Some(delay), jitter)

final case class Retry(backoff: Backoff = Backoff.default, attempts: Int = 5):
  if attempts < 1 then throw InvalidConfiguration("attempts must be at least 1")

object Retry:
  val default: Retry = Retry()

final case class Errand[A] private (name: String, retryPolicy: Retry, keyScope: Option[KeyScope], retention: Option[FiniteDuration]):
  def apply(payload: A): Submission[A] = Submission(this, payload)

  def retry(backoff: Backoff, attempts: Int): Errand[A] =
    copy(retryPolicy = Retry(backoff, attempts), keyScope = keyScope)

  def attempts: Int = retryPolicy.attempts

  def withKeyScope(scope: KeyScope): Errand[A] = copy(keyScope = Some(scope))

  def withoutKeyScopeOverride: Errand[A] = copy(keyScope = None)

  def effectiveKeyScope(default: KeyScope): KeyScope = keyScope.getOrElse(default)

  def withRetention(value: FiniteDuration): Errand[A] =
    if value.toMillis < 0 then throw InvalidConfiguration("retention must not be negative")
    copy(retention = Some(value))

object Errand:
  def apply[A](name: String): Errand[A] =
    if name.isEmpty then throw InvalidConfiguration("errand name must not be empty")
    if name != name.trim then throw InvalidConfiguration("errand name must not have leading or trailing whitespace")
    new Errand[A](name, Retry.default, None, None)

final case class Submission[A](errand: Errand[A], payload: A)

final case class Run[A](
    id: RunId,
    name: String,
    payload: A,
    attempt: Int,
    maxAttempts: Int,
    enqueuedAt: Instant,
    startedAt: Instant,
)

final class Permanent(val cause: Throwable) extends RuntimeException(cause)

object Permanent:
  def apply(cause: Throwable): Permanent = new Permanent(cause)
  def apply(message: String): Permanent  = new Permanent(new RuntimeException(message))

enum FailureKind:
  case Handler
  case Permanent
  case Decode
  case Abandoned
  case Cancelled

final case class Failure(kind: FailureKind, message: String)

object RunIds:
  private val random = new java.security.SecureRandom()

  def newId(): RunId =
    val bytes  = new Array[Byte](16)
    val millis = System.currentTimeMillis()
    random.nextBytes(bytes)
    bytes(0) = ((millis >>> 40) & 0xff).toByte
    bytes(1) = ((millis >>> 32) & 0xff).toByte
    bytes(2) = ((millis >>> 24) & 0xff).toByte
    bytes(3) = ((millis >>> 16) & 0xff).toByte
    bytes(4) = ((millis >>> 8) & 0xff).toByte
    bytes(5) = (millis & 0xff).toByte
    bytes(6) = ((bytes(6) & 0x0f) | 0x70).toByte
    bytes(8) = ((bytes(8) & 0x3f) | 0x80).toByte
    val hex    = bytes.map(byte => f"${byte & 0xff}%02x")
    RunId(s"${hex.slice(0, 4).mkString}-${hex.slice(4, 6).mkString}-${hex.slice(6, 8).mkString}-${hex.slice(8, 10).mkString}-${hex.slice(10, 16).mkString}")

  def occurrenceId(scheduleId: ScheduleId, instant: Instant): RunId =
    RunId(s"sched:${scheduleId.value}:${instant.toEpochMilli}")
