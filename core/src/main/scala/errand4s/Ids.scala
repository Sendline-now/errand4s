package errand4s

opaque type RunId = String

object RunId:
  def apply(value: String): RunId         = value
  given ordering: Ordering[RunId]         = Ordering.String
  extension (id: RunId) def value: String = id

opaque type ScheduleId = String

object ScheduleId:
  def apply(value: String): ScheduleId         = value
  given ordering: Ordering[ScheduleId]         = Ordering.String
  extension (id: ScheduleId) def value: String = id

opaque type WorkerId = String

object WorkerId:
  def apply(value: String): WorkerId         = value
  given ordering: Ordering[WorkerId]         = Ordering.String
  extension (id: WorkerId) def value: String = id
