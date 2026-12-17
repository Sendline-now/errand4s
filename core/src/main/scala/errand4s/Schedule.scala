package errand4s

import java.time.{DayOfWeek, Instant, LocalDate, LocalDateTime, LocalTime, ZoneId}

import scala.concurrent.duration.FiniteDuration

enum Missed:
  case Skip
  case Once
  case All

final case class ScheduleWindow(from: Instant, through: Instant, grace: FiniteDuration)

sealed trait ScheduleRule:
  def firstAfter(now: Instant): Option[Instant]
  def occurrences(fromInclusive: Instant, through: Instant): List[Instant]
  def occurrencesLimited(fromInclusive: Instant, through: Instant, limit: Int): List[Instant]
  def occurrencesAfter(fromInclusive: Instant, afterExclusive: Instant, through: Instant, limit: Int): List[Instant]
  def latestAtOrBefore(fromInclusive: Instant, through: Instant): Option[Instant]
  def nextAfter(anchor: Instant, after: Instant): Option[Instant]

final case class Every(interval: FiniteDuration) extends ScheduleRule:
  require(interval.toMillis > 0, "Every interval must be positive")

  def firstAfter(now: Instant): Option[Instant] = Some(now.plusMillis(interval.toMillis))

  def occurrences(fromInclusive: Instant, through: Instant): List[Instant] =
    if fromInclusive.isAfter(through) then Nil
    else
      val builder = List.newBuilder[Instant]
      var current = fromInclusive
      var count   = 0
      while !current.isAfter(through) && count < ScheduleLimits.MaxOccurrences do
        builder += current
        count += 1
        current = current.plusMillis(interval.toMillis)
      if count >= ScheduleLimits.MaxOccurrences && !current.isAfter(through) then throw IllegalArgumentException("the schedule window contains too many occurrences")
      builder.result()

  def occurrencesLimited(fromInclusive: Instant, through: Instant, limit: Int): List[Instant] =
    if limit <= 0 || fromInclusive.isAfter(through) then Nil
    else
      val step      = interval.toMillis
      val available = (through.toEpochMilli - fromInclusive.toEpochMilli) / step + 1
      val count     = math.min(limit.toLong, available).toInt
      List.tabulate(count)(index => fromInclusive.plusMillis(index.toLong * step))

  def occurrencesAfter(fromInclusive: Instant, afterExclusive: Instant, through: Instant, limit: Int): List[Instant] =
    if limit <= 0 || fromInclusive.isAfter(through) || through.isBefore(afterExclusive) then Nil
    else
      val step      = interval.toMillis
      val startStep = if afterExclusive.isBefore(fromInclusive) then 0L else (afterExclusive.toEpochMilli - fromInclusive.toEpochMilli) / step + 1
      val start     = fromInclusive.plusMillis(startStep * step)
      occurrencesLimited(start, through, limit)

  def latestAtOrBefore(fromInclusive: Instant, through: Instant): Option[Instant] =
    if fromInclusive.isAfter(through) then None
    else
      val step  = interval.toMillis
      val count = (through.toEpochMilli - fromInclusive.toEpochMilli) / step
      Some(fromInclusive.plusMillis(count * step))

  def nextAfter(anchor: Instant, after: Instant): Option[Instant] =
    if anchor.isAfter(after) then Some(anchor)
    else
      val step  = interval.toMillis
      val delta = after.toEpochMilli - anchor.toEpochMilli
      val n     = delta / step + 1
      Some(anchor.plusMillis(n * step))

private[errand4s] object ScheduleLimits:
  val MaxOccurrences: Int = 1_000_000
  val MaxScanDays: Int    = 366 * 20

final case class Cron(expression: String, zone: ZoneId) extends ScheduleRule:
  private val spec = CronParser.parse(expression)

  private[errand4s] def cronSpec: CronSpec = spec

  def firstAfter(now: Instant): Option[Instant] = CronScan.nextAfter(this, now)

  def nextAfter(after: Instant): Option[Instant] = CronScan.nextAfter(this, after)

  def occurrences(fromInclusive: Instant, through: Instant): List[Instant] =
    CronScan.occurrences(this, fromInclusive, through)

  def occurrencesLimited(fromInclusive: Instant, through: Instant, limit: Int): List[Instant] =
    CronScan.occurrencesLimited(this, fromInclusive, through, limit)

  def occurrencesAfter(fromInclusive: Instant, afterExclusive: Instant, through: Instant, limit: Int): List[Instant] =
    if through.isBefore(afterExclusive) || limit <= 0 then Nil
    else
      val start = if afterExclusive.isBefore(fromInclusive) then fromInclusive else afterExclusive.plusMillis(1)
      CronScan.occurrencesLimited(this, start, through, limit)

  def latestAtOrBefore(fromInclusive: Instant, through: Instant): Option[Instant] =
    CronScan.latestAtOrBefore(this, fromInclusive, through)

  def nextAfter(anchor: Instant, after: Instant): Option[Instant] = CronScan.nextAfter(this, after)

private[errand4s] final case class CronSpec(
    minutes: Vector[Int],
    hours: Vector[Int],
    daysOfMonth: Set[Int],
    months: Set[Int],
    daysOfWeek: Set[Int],
    domStar: Boolean,
    dowStar: Boolean,
):
  def dateMatches(date: LocalDate): Boolean =
    if !months.contains(date.getMonthValue) then false
    else
      val domMatch = daysOfMonth.contains(date.getDayOfMonth)
      val dow      = date.getDayOfWeek match
        case DayOfWeek.SUNDAY => 0
        case day              => day.getValue
      val dowMatch = daysOfWeek.contains(dow)
      if domStar && dowStar then true
      else if domStar then dowMatch
      else if dowStar then domMatch
      else domMatch || dowMatch

private[errand4s] object CronParser:
  private val monthNames = Map(
    "JAN" -> 1,
    "FEB" -> 2,
    "MAR" -> 3,
    "APR" -> 4,
    "MAY" -> 5,
    "JUN" -> 6,
    "JUL" -> 7,
    "AUG" -> 8,
    "SEP" -> 9,
    "OCT" -> 10,
    "NOV" -> 11,
    "DEC" -> 12,
  )
  private val dayNames   = Map("SUN" -> 0, "MON" -> 1, "TUE" -> 2, "WED" -> 3, "THU" -> 4, "FRI" -> 5, "SAT" -> 6)

  def parse(expression: String): CronSpec =
    val parts  = expression.trim.split("\\s+").toList
    if parts.length != 5 then throw IllegalArgumentException(s"a cron expression has five fields, got '$expression'")
    val domRaw = parts(2).trim
    val dowRaw = parts(4).trim
    CronSpec(
      minutes = parseField(parts(0), 0, 59, Map.empty, wrapDow = false),
      hours = parseField(parts(1), 0, 23, Map.empty, wrapDow = false),
      daysOfMonth = parseField(parts(2), 1, 31, Map.empty, wrapDow = false).toSet,
      months = parseField(parts(3), 1, 12, monthNames, wrapDow = false).toSet,
      daysOfWeek = parseField(parts(4), 0, 7, dayNames, wrapDow = true).toSet,
      domStar = domRaw == "*" || domRaw == "?",
      dowStar = dowRaw == "*" || dowRaw == "?",
    )

  private def parseField(raw: String, min: Int, max: Int, names: Map[String, Int], wrapDow: Boolean): Vector[Int] =
    val value  = raw.trim
    if value.isEmpty then throw IllegalArgumentException("empty cron field")
    val tokens = value.split(",", -1).toList
    val values = tokens.flatMap(token => parseToken(token, min, max, names, wrapDow))
    if values.isEmpty then throw IllegalArgumentException(s"empty cron field '$raw'")
    values.distinct.sorted.toVector

  private def parseToken(rawToken: String, min: Int, max: Int, names: Map[String, Int], wrapDow: Boolean): List[Int] =
    val token             = rawToken.trim
    if token.isEmpty then throw IllegalArgumentException("empty cron field element")
    val slash             = token.split("/", -1).toList
    if slash.length > 2 then throw IllegalArgumentException(s"invalid cron step '$rawToken'")
    val (rangePart, step) = slash match
      case List(one)  => (one, 1)
      case List(a, b) => (a, parseNumber(b))
      case _          => throw IllegalArgumentException(s"invalid cron element '$rawToken'")
    if step <= 0 then throw IllegalArgumentException(s"cron step must be positive in '$rawToken'")
    val (from, to)        =
      if rangePart == "*" || rangePart == "?" then (min, max)
      else
        val dash = rangePart.split("-", -1).toList
        dash match
          case List(one)  =>
            val n = parseValue(one, names)
            if slash.length == 2 then (n, max) else (n, n)
          case List(a, b) => (parseValue(a, names), parseValue(b, names))
          case _          => throw IllegalArgumentException(s"invalid cron range '$rawToken'")

    if from < min || to > max || from > to then throw IllegalArgumentException(s"cron value out of range in '$rawToken'")
    val collected = List.newBuilder[Int]
    var current   = from
    while current <= to do
      collected += (if wrapDow && current == 7 then 0 else current)
      current += step
    collected.result()

  private def parseNumber(value: String): Int =
    value.toIntOption.getOrElse(throw IllegalArgumentException(s"invalid cron number '$value'"))

  private def parseValue(value: String, names: Map[String, Int]): Int =
    val upper = value.trim.toUpperCase
    names.getOrElse(upper, parseNumber(upper))

private[errand4s] object CronScan:
  private def resolve(ldt: LocalDateTime, zone: ZoneId): Instant =
    val offsets = zone.getRules.getValidOffsets(ldt)
    val count   = offsets.size()
    if count == 1 then ldt.toInstant(offsets.get(0))
    else if count >= 2 then
      val first  = ldt.toInstant(offsets.get(0))
      val second = ldt.toInstant(offsets.get(1))
      if first.isBefore(second) then first else second
    else
      val transition = zone.getRules.getTransition(ldt)
      if transition != null && transition.isGap then transition.getInstant
      else ldt.atZone(zone).toInstant

  private def candidates(spec: CronSpec, date: LocalDate): Iterator[LocalDateTime] =
    val hours   = spec.hours.iterator
    val minutes = spec.minutes
    hours.flatMap(hour => minutes.iterator.map(minute => LocalDateTime.of(date, LocalTime.of(hour, minute))))

  def nextAfter(cron: Cron, after: Instant): Option[Instant] =
    val zone                    = cron.zone
    val spec                    = cron.cronSpec
    var date                    = after.atZone(zone).toLocalDate.minusDays(1)
    var days                    = 0
    var result: Option[Instant] = None
    while result.isEmpty && days < ScheduleLimits.MaxScanDays do
      if spec.dateMatches(date) then
        val it = candidates(spec, date)
        while it.hasNext && result.isEmpty do
          val instant = resolve(it.next(), zone)
          if instant.isAfter(after) then result = Some(instant)
      if result.isEmpty then
        date = date.plusDays(1)
        days += 1
    result

  def occurrences(cron: Cron, fromInclusive: Instant, through: Instant): List[Instant] =
    val limit = ScheduleLimits.MaxOccurrences + 1
    val found = occurrencesLimited(cron, fromInclusive, through, limit)
    if found.size > ScheduleLimits.MaxOccurrences then throw IllegalArgumentException("the schedule window contains too many occurrences")
    found

  def occurrencesLimited(cron: Cron, fromInclusive: Instant, through: Instant, limit: Int): List[Instant] =
    if limit <= 0 || fromInclusive.isAfter(through) then Nil
    else
      val zone                      = cron.zone
      val spec                      = cron.cronSpec
      val startDate                 = fromInclusive.atZone(zone).toLocalDate.minusDays(1)
      val builder                   = List.newBuilder[Instant]
      var previous: Option[Instant] = None
      var date                      = startDate
      var days                      = 0
      var stop                      = false
      var count                     = 0
      while !stop && days < ScheduleLimits.MaxScanDays do
        if spec.dateMatches(date) then
          val it = candidates(spec, date)
          while it.hasNext && !stop do
            val instant = resolve(it.next(), zone)
            if instant.isAfter(through) then stop = true
            else
              val inRange = !instant.isBefore(fromInclusive)
              val fresh   = previous.forall(prev => !prev.equals(instant))
              if inRange && fresh then
                builder += instant
                previous = Some(instant)
                count += 1
                if count >= limit then stop = true
              else if !inRange then previous = Some(instant)
        if !stop then
          date = date.plusDays(1)
          days += 1
      builder.result()

  def latestAtOrBefore(cron: Cron, fromInclusive: Instant, through: Instant): Option[Instant] =
    if through.isBefore(fromInclusive) then None
    else
      val zone                    = cron.zone
      val spec                    = cron.cronSpec
      var date                    = through.atZone(zone).toLocalDate
      var days                    = 0
      var result: Option[Instant] = None
      while result.isEmpty && days < ScheduleLimits.MaxScanDays do
        if spec.dateMatches(date) then
          val hours      = spec.hours.reverseIterator
          val minutes    = spec.minutes.reverse
          val candidates = for
            hour   <- hours
            minute <- minutes.iterator
          yield LocalDateTime.of(date, LocalTime.of(hour, minute))
          val found      = candidates.map(ldt => resolve(ldt, zone)).find(instant => !instant.isBefore(fromInclusive) && !instant.isAfter(through))
          result = found
        if result.isEmpty then
          date = date.minusDays(1)
          days += 1
      result

object ScheduleMath:
  val DefaultChunk: Int = 1000

  final case class Advanced(occurrences: List[Instant], nextAt: Option[Instant], nextFrom: Option[Instant] = None)

  def advance(rule: ScheduleRule, missed: Missed, grace: FiniteDuration, fromInclusive: Instant, through: Instant): Advanced =
    val result = advanceChunk(rule, missed, grace, fromInclusive, through, ScheduleLimits.MaxOccurrences)
    if result.nextFrom.nonEmpty then throw IllegalArgumentException("the schedule window contains too many occurrences")
    result

  def advanceChunk(
      rule: ScheduleRule,
      missed: Missed,
      grace: FiniteDuration,
      fromInclusive: Instant,
      through: Instant,
      max: Int,
  ): Advanced =
    val threshold = through.minusMillis(math.max(0L, grace.toMillis))
    missed match
      case Missed.Skip =>
        Advanced(rule.occurrencesAfter(fromInclusive, threshold, through, ScheduleLimits.MaxOccurrences), rule.nextAfter(fromInclusive, through))
      case Missed.Once =>
        val current = rule.occurrencesAfter(fromInclusive, threshold, through, ScheduleLimits.MaxOccurrences)
        val late    = rule.latestAtOrBefore(fromInclusive, threshold).toList
        Advanced(current ++ late, rule.nextAfter(fromInclusive, through))
      case Missed.All  =>
        val occurrences = rule.occurrencesLimited(fromInclusive, through, math.max(1, max))
        val next        = occurrences.lastOption.flatMap(last => rule.nextAfter(last, last)).filterNot(_.isAfter(through))
        next match
          case Some(following) => Advanced(occurrences, None, Some(following))
          case None            => Advanced(occurrences, rule.nextAfter(fromInclusive, through), None)
