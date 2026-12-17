package errand4s.mongo.internal

import java.time.{Instant, ZoneId}
import java.util.concurrent.TimeUnit

import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters.given

import org.bson.{BsonArray, BsonDateTime, BsonDocument, BsonDouble, BsonInt32, BsonInt64, BsonNull, BsonString, BsonValue}

import errand4s.*

object MongoBson:
  def encodeFailure(failure: Failure): BsonDocument =
    doc("kind" -> str(failureKindText(failure.kind)), "message" -> str(failure.message))

  def decodeFailure(document: BsonDocument): Option[Failure] =
    if document.containsKey("lastError") && document.get("lastError").isDocument then
      val error = document.get("lastError").asDocument()
      val kind  = decodeFailureKind(if error.containsKey("kind") then error.getString("kind").getValue else "handler")
      Some(Failure(kind, if error.containsKey("message") then error.getString("message").getValue else ""))
    else None

  def failureKindText(kind: FailureKind): String = kind match
    case FailureKind.Handler   => "handler"
    case FailureKind.Permanent => "permanent"
    case FailureKind.Decode    => "decode"
    case FailureKind.Abandoned => "abandoned"
    case FailureKind.Cancelled => "cancelled"

  def decodeFailureKind(text: String): FailureKind = text match
    case "handler"   => FailureKind.Handler
    case "permanent" => FailureKind.Permanent
    case "decode"    => FailureKind.Decode
    case "abandoned" => FailureKind.Abandoned
    case "cancelled" => FailureKind.Cancelled
    case _           => FailureKind.Handler

  def encodeRetry(retry: Retry): BsonDocument =
    doc(
      "kind"      -> str(retry.backoff.kind match
        case BackoffKind.Exponential => "exponential"
        case BackoffKind.Fixed       => "fixed"),
      "initialMs" -> long(retry.backoff.initial.toMillis),
      "factor"    -> new BsonDouble(retry.backoff.factor),
      "maxMs"     -> retry.backoff.max.fold[BsonValue](BsonNull.VALUE)(value => long(value.toMillis)),
      "jitter"    -> new BsonDouble(retry.backoff.jitter),
    )

  def decodeRetry(document: BsonDocument, maxAttempts: Int): Retry =
    val kind    = if document.getString("kind").getValue == "exponential" then BackoffKind.Exponential else BackoffKind.Fixed
    val initial = FiniteDuration(document.getNumber("initialMs").longValue, TimeUnit.MILLISECONDS)
    val factor  = document.getNumber("factor").doubleValue
    val max     =
      if document.containsKey("maxMs") && document.get("maxMs").isNumber then Some(FiniteDuration(document.getNumber("maxMs").longValue, TimeUnit.MILLISECONDS))
      else None
    val jitter  = if document.containsKey("jitter") then document.getNumber("jitter").doubleValue else 0.5
    Retry(Backoff(kind, initial, factor, max, jitter), maxAttempts)

  def encodeRule(rule: ScheduleRule): BsonDocument = rule match
    case Cron(expression, zone) => doc("kind" -> str("cron"), "expression" -> str(expression), "zone" -> str(zone.getId))
    case Every(interval)        => doc("kind" -> str("every"), "intervalMs" -> long(interval.toMillis))

  def decodeRule(document: BsonDocument): ScheduleRule =
    document.getString("kind").getValue match
      case "cron"  => Cron(document.getString("expression").getValue, ZoneId.of(document.getString("zone").getValue))
      case "every" => Every(FiniteDuration(document.getNumber("intervalMs").longValue, TimeUnit.MILLISECONDS))
      case other   => throw IllegalArgumentException(s"unknown schedule rule '$other'")

  def missedText(missed: Missed): String = missed match
    case Missed.Skip => "skip"
    case Missed.Once => "once"
    case Missed.All  => "all"

  def decodeMissed(text: String): Missed = text match
    case "skip" => Missed.Skip
    case "once" => Missed.Once
    case "all"  => Missed.All
    case _      => Missed.Once

  def encodeWindow(window: ScheduleWindow): BsonDocument =
    doc(
      "from"    -> new BsonDateTime(window.from.toEpochMilli),
      "through" -> new BsonDateTime(window.through.toEpochMilli),
      "graceMs" -> long(window.grace.toMillis),
    )

  def decodeWindow(document: BsonDocument): ScheduleWindow =
    ScheduleWindow(
      instantOf(document, "from"),
      instantOf(document, "through"),
      FiniteDuration(document.getNumber("graceMs").longValue, TimeUnit.MILLISECONDS),
    )

  def idOf(document: BsonDocument): Option[String] =
    if document.containsKey("_id") && document.get("_id").isString then Some(document.getString("_id").getValue) else None

  def intValue(document: BsonDocument, fieldName: String): Int =
    document.getNumber(fieldName).intValue

  def longValue(document: BsonDocument, fieldName: String): Long =
    if document.containsKey(fieldName) && document.get(fieldName).isNumber then document.getNumber(fieldName).longValue else 0L

  def instantOf(document: BsonDocument, fieldName: String): Instant =
    Instant.ofEpochMilli(document.getDateTime(fieldName).getValue)

  def isDuplicate(error: Throwable): Boolean =
    error match
      case mongo: com.mongodb.MongoException if mongo.getCode == 11000 => true
      case _                                                           => Option(error.getMessage).exists(message => message.contains("E11000") || message.contains("duplicate key"))

  def doc(entries: (String, BsonValue)*): BsonDocument =
    val result = new BsonDocument()
    entries.foreach { case (key, value) => result.put(key, value): Unit }
    result

  def arr(values: BsonValue*): BsonArray = new BsonArray(values.asJava)

  def str(value: String): BsonString = new BsonString(value)

  def int(value: Int): BsonInt32 = new BsonInt32(value)

  def long(value: Long): BsonInt64 = new BsonInt64(value)

  def bool(value: Boolean): org.bson.BsonBoolean = new org.bson.BsonBoolean(value)

  def lit(value: BsonValue): BsonDocument = doc("$literal" -> value)

  def litString(value: String): BsonDocument = lit(str(value))

  val nowExpr: BsonString = BsonString("$$NOW")

  def field(name: String): BsonString = BsonString("$" + name)

  def add(left: BsonValue, right: BsonValue): BsonDocument = doc("$add" -> arr(left, right))

  def eqValue(left: BsonValue, right: BsonValue): BsonDocument = doc("$eq" -> arr(left, right))

  def and(parts: BsonValue*): BsonDocument = doc("$and" -> arr(parts*))

  def cond(condition: BsonValue, ifTrue: BsonValue, ifFalse: BsonValue): BsonDocument =
    doc("$cond" -> arr(condition, ifTrue, ifFalse))

  def unset(fields: String*): BsonDocument =
    doc("$unset" -> new BsonArray(fields.map(value => str(value): BsonValue).asJava))

  def isMissing(fieldName: String): BsonDocument =
    doc("$eq" -> arr(doc("$type" -> field(fieldName)), str("missing")))

  def inStrings(values: List[String]): BsonDocument =
    doc("$in" -> new BsonArray(values.map(value => str(value): BsonValue).asJava))
