package errand4s

import scala.concurrent.duration.FiniteDuration

sealed abstract class ErrandException(message: String) extends RuntimeException(message)

class InvalidConfiguration(message: String) extends ErrandException(message)

final class DuplicateHandler(val errandName: String) extends InvalidConfiguration(s"duplicate handler for errand '$errandName'")

final class InvalidBackoff(message: String) extends ErrandException(message)

final class HandlerTimedOut(val limit: FiniteDuration) extends ErrandException(s"handler exceeded its $limit timeout")

final class UnreadableSchedules(val schedules: List[ScheduleId])
    extends ErrandException(s"no rule could be read for ${schedules.mkString(", ")}: it was stored by another version, or edited by hand")
